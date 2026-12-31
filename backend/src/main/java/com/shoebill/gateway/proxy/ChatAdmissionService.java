package com.shoebill.gateway.proxy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shoebill.gateway.config.GatewayErrorCodes;
import com.shoebill.gateway.config.ShoebillProperties;
import com.shoebill.gateway.mapper.entity.UsageRecordRow;
import com.shoebill.gateway.quota.QuotaSyncProducer;
import com.shoebill.gateway.records.UsageRecordWriter;
import com.shoebill.gateway.snapshot.ConfigSnapshotStore;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.GroupModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.KeyIdentity;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.ModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.UserIdentity;
import com.shoebill.gateway.web.ApiErrorResponse;
import com.shoebill.gateway.web.BizException;
import com.shoebill.gateway.web.DependencyExceptions;
import com.shoebill.ratelimiter.AcquireCommand;
import com.shoebill.ratelimiter.AcquireDecision;
import com.shoebill.ratelimiter.CancelResult;
import com.shoebill.ratelimiter.LeaseHandle;
import com.shoebill.ratelimiter.QuotaCommand;
import com.shoebill.ratelimiter.QuotaResult;
import com.shoebill.ratelimiter.RateLimiterFacade;
import com.shoebill.reporter.RequestMetricEvent;
import com.shoebill.reporter.ShoebillReporter;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.stereotype.Service;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

@Service
public class ChatAdmissionService {

    private static final Logger log = LoggerFactory.getLogger(ChatAdmissionService.class);
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");
    private static final DateTimeFormatter TS_FMT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final String QUEUE_TIMEOUT_MSG = "Queue wait timeout exceeded.";
    private static final String DEP_UNAVAILABLE_MSG = "Service temporarily unavailable, please try again later.";

    private final ConfigSnapshotStore snapshotStore;
    private final RateLimiterFacade rateLimiterFacade;
    private final TokenEstimator tokenEstimator;
    private final PendingRequestRegistry pendingRequestRegistry;
    private final UpstreamRequestFactory upstreamRequestFactory;
    private final HttpClient upstreamHttpClient;
    private final ExecutorService admissionExecutor;
    private final ExecutorService upstreamIoExecutor;
    private final ExecutorService streamWriterExecutor;
    private final ExecutorService quotaSyncExecutor;
    private final ScheduledExecutorService queueHeartbeatScheduler;
    private final QuotaSyncProducer quotaSyncProducer;
    private final UsageRecordWriter usageRecordWriter;
    private final ShoebillReporter reporter;
    private final ShoebillProperties properties;
    private final ObjectMapper objectMapper;

    public ChatAdmissionService(
            ConfigSnapshotStore snapshotStore,
            RateLimiterFacade rateLimiterFacade,
            TokenEstimator tokenEstimator,
            PendingRequestRegistry pendingRequestRegistry,
            UpstreamRequestFactory upstreamRequestFactory,
            HttpClient upstreamHttpClient,
            ExecutorService admissionExecutor,
            ExecutorService upstreamIoExecutor,
            ExecutorService streamWriterExecutor,
            ExecutorService quotaSyncExecutor,
            ScheduledExecutorService queueHeartbeatScheduler,
            QuotaSyncProducer quotaSyncProducer,
            UsageRecordWriter usageRecordWriter,
            ShoebillReporter reporter,
            ShoebillProperties properties,
            ObjectMapper objectMapper
    ) {
        this.snapshotStore = snapshotStore;
        this.rateLimiterFacade = rateLimiterFacade;
        this.tokenEstimator = tokenEstimator;
        this.pendingRequestRegistry = pendingRequestRegistry;
        this.upstreamRequestFactory = upstreamRequestFactory;
        this.upstreamHttpClient = upstreamHttpClient;
        this.admissionExecutor = admissionExecutor;
        this.upstreamIoExecutor = upstreamIoExecutor;
        this.streamWriterExecutor = streamWriterExecutor;
        this.quotaSyncExecutor = quotaSyncExecutor;
        this.queueHeartbeatScheduler = queueHeartbeatScheduler;
        this.quotaSyncProducer = quotaSyncProducer;
        this.usageRecordWriter = usageRecordWriter;
        this.reporter = reporter;
        this.properties = properties;
        this.objectMapper = objectMapper;
    }

    public List<ModelPolicy> listAllowedModels(String authorizationHeader) {
        GatewayConfigSnapshot snap = snapshotStore.get();
        KeyIdentity identity = authenticateKey(authorizationHeader, snap);
        UserIdentity user = snap.byUserId().get(identity.userId());
        if (user == null || !"active".equals(user.status())) {
            throw new BizException(401, GatewayErrorCodes.INVALID_API_KEY, "Invalid or disabled API key.");
        }
        List<ModelPolicy> allowed = new ArrayList<>();
        for (ModelPolicy model : snap.byModelId().values()) {
            if (!"active".equals(model.status())) {
                continue;
            }
            if (snap.findGroupModel(user.groupId(), model.modelId()) != null) {
                allowed.add(model);
            }
        }
        return allowed;
    }

    public PrecheckedContext precheckIdentityAndModel(String authorizationHeader, String modelCode) {
        return precheckIdentityAndModel(authorizationHeader, modelCode, null);
    }

    public PrecheckedContext precheckIdentityAndModel(
            String authorizationHeader,
            String modelCode,
            String reasoningEffort
    ) {
        GatewayConfigSnapshot snap = snapshotStore.get();
        LocalDateTime arriveTime = LocalDateTime.now(SHANGHAI);
        long arriveAtMs = System.currentTimeMillis();
        String requestId = UUID.randomUUID().toString();

        KeyIdentity identity;
        try {
            identity = authenticateKey(authorizationHeader, snap);
        } catch (BizException ex) {
            recordExcludedReject(requestId, null, null, null, null, null, modelCode, reasoningEffort,
                    arriveTime, "invalid_api_key");
            throw ex;
        }

        UserIdentity user = snap.byUserId().get(identity.userId());
        if (user == null || !"active".equals(user.status())) {
            recordExcludedReject(requestId, identity.apiKeyId(), identity.userId(), identity.groupId(),
                    null, null, modelCode, reasoningEffort, arriveTime, "invalid_api_key");
            throw new BizException(401, GatewayErrorCodes.INVALID_API_KEY, "Invalid or disabled API key.");
        }

        ModelPolicy model = snap.byModelCode().get(modelCode);
        if (model == null || !"active".equals(model.status())) {
            recordExcludedReject(requestId, identity.apiKeyId(), user.userId(), user.groupId(),
                    null, null, modelCode, reasoningEffort, arriveTime, "model_not_found");
            throw new BizException(404, GatewayErrorCodes.MODEL_NOT_FOUND, "Requested model does not exist or is disabled.");
        }

        GroupModelPolicy gm = snap.findGroupModel(user.groupId(), model.modelId());
        if (gm == null) {
            recordExcludedReject(requestId, identity.apiKeyId(), user.userId(), user.groupId(),
                    model.providerId(), model.modelId(), model.modelCode(), reasoningEffort, arriveTime, "model_forbidden");
            throw new BizException(403, GatewayErrorCodes.MODEL_FORBIDDEN, "Your user group is not authorized for this model.");
        }

        return new PrecheckedContext(requestId, snap, identity, user, model, gm, arriveAtMs, arriveTime);
    }

    public SseEmitter submitStreamAdmission(PrecheckedContext ctx, JsonNode rootNode) {
        SseEmitter emitter = new SseEmitter(0L);
        long maxWaitSec = ctx.model().maxWaitSeconds() > 0L
                ? ctx.model().maxWaitSeconds()
                : ctx.snapshot().defaultMaxWaitSeconds();
        long deadlineMs = ctx.arriveAtMs() + maxWaitSec * 1000L;
        String liteTopic = "q_" + ctx.user().groupId() + "_" + ctx.model().modelId() + "_" + ctx.user().userId();

        long inputEst = tokenEstimator.estimateInputTokens(rootNode.get("messages"));
        long outputEst = tokenEstimator.estimateOutputTokens(rootNode, ctx.model().maxOutputTokens());
        long estTokens = inputEst + outputEst;
        String reasoningEffort = TokenSettlementMath.extractReasoningEffort(rootNode);
        Map<String, Object> bodyMap = upstreamRequestFactory.convertBody(rootNode);

        LeaseHandle lease = new LeaseHandle(
                ctx.requestId(),
                ctx.user().userId(),
                ctx.user().groupId(),
                ctx.model().modelId(),
                estTokens,
                ctx.groupModel().groupTpm()
        );
        PendingRequest pr = new PendingRequest(
                ctx.requestId(),
                true,
                ctx.arriveAtMs(),
                deadlineMs,
                lease,
                liteTopic,
                emitter,
                null,
                reasoningEffort
        );
        submitAdmissionTask(ctx, pr, bodyMap, reasoningEffort, inputEst, estTokens, maxWaitSec);
        return emitter;
    }

    public DeferredResult<ResponseEntity<String>> submitNonStreamAdmission(PrecheckedContext ctx, JsonNode rootNode) {
        DeferredResult<ResponseEntity<String>> deferred = new DeferredResult<>(0L);
        long maxWaitSec = ctx.model().maxWaitSeconds() > 0L
                ? ctx.model().maxWaitSeconds()
                : ctx.snapshot().defaultMaxWaitSeconds();
        long deadlineMs = ctx.arriveAtMs() + maxWaitSec * 1000L;
        String liteTopic = "q_" + ctx.user().groupId() + "_" + ctx.model().modelId() + "_" + ctx.user().userId();

        long inputEst = tokenEstimator.estimateInputTokens(rootNode.get("messages"));
        long outputEst = tokenEstimator.estimateOutputTokens(rootNode, ctx.model().maxOutputTokens());
        long estTokens = inputEst + outputEst;
        String reasoningEffort = TokenSettlementMath.extractReasoningEffort(rootNode);
        Map<String, Object> bodyMap = upstreamRequestFactory.convertBody(rootNode);

        LeaseHandle lease = new LeaseHandle(
                ctx.requestId(),
                ctx.user().userId(),
                ctx.user().groupId(),
                ctx.model().modelId(),
                estTokens,
                ctx.groupModel().groupTpm()
        );
        PendingRequest pr = new PendingRequest(
                ctx.requestId(),
                false,
                ctx.arriveAtMs(),
                deadlineMs,
                lease,
                liteTopic,
                null,
                deferred,
                reasoningEffort
        );
        submitAdmissionTask(ctx, pr, bodyMap, reasoningEffort, inputEst, estTokens, maxWaitSec);
        return deferred;
    }

    private void submitAdmissionTask(
            PrecheckedContext ctx,
            PendingRequest pr,
            Map<String, Object> bodyMap,
            String reasoningEffort,
            long inputEst,
            long estTokens,
            long maxWaitSec
    ) {
        try {
            admissionExecutor.execute(() -> runAdmissionSafely(ctx, pr, bodyMap, reasoningEffort, inputEst, estTokens, maxWaitSec));
        } catch (RejectedExecutionException ex) {
            log.error("Admission executor queue saturated for request {}", pr.requestId(), ex);
            deliverAsyncRejected(ctx, pr, 503, GatewayErrorCodes.DEPENDENCY_UNAVAILABLE, DEP_UNAVAILABLE_MSG,
                    "dependency_unavailable", "none", "failed", ex);
        }
    }

    private void runAdmissionSafely(
            PrecheckedContext ctx,
            PendingRequest pr,
            Map<String, Object> bodyMap,
            String reasoningEffort,
            long inputEst,
            long estTokens,
            long maxWaitSec
    ) {
        try {
            // 1. Step 5: USD spending quota check (allow if remaining > $0; deduct exact cost on finish)
            if (ctx.user().quotaLimit() != null) {
                long periodMs = ChatStreamSession.resolvePeriodMs(ctx.user().quotaPeriod());
                long initStartMs = ctx.user().quotaWindowStartTime() == null
                        ? ctx.arriveAtMs()
                        : ctx.user().quotaWindowStartTime().atZone(SHANGHAI).toInstant().toEpochMilli();
                QuotaResult qr = rateLimiterFacade.quota(new QuotaCommand(
                        "check",
                        ctx.user().userId(),
                        TokenSettlementMath.usdToMicro(ctx.user().quotaLimit()),
                        periodMs,
                        initStartMs,
                        TokenSettlementMath.usdToMicro(ctx.user().quotaUsed()),
                        0L
                ));
                if (!qr.ok()) {
                    String resetStr = qr.resetMs() > 0L
                            ? LocalDateTime.ofInstant(Instant.ofEpochMilli(qr.resetMs()), SHANGHAI).format(TS_FMT)
                            : LocalDateTime.now(SHANGHAI).format(TS_FMT);
                    deliverInsufficientQuota(ctx, pr,
                            TokenSettlementMath.normalizeDisplayDecimal(TokenSettlementMath.microToUsd(qr.remainingMicro())),
                            resetStr);
                    return;
                }
            }

            // 2. Register callbacks and Acquire / Enqueue
            long userConcLimit = ctx.groupModel().userConcurrencyLimit() > 0L
                    ? ctx.groupModel().userConcurrencyLimit()
                    : ctx.model().defaultUserConcurrency();
            GatewayConfigSnapshot.GroupPolicy groupPolicy = ctx.snapshot().byGroupId().get(ctx.user().groupId());
            long groupDefaultQueue = (groupPolicy != null && groupPolicy.defaultUserQueueLimit() > 0L)
                    ? groupPolicy.defaultUserQueueLimit()
                    : ctx.snapshot().defaultUserQueueLimit();
            long userQueueLimit = ctx.groupModel().userQueueLimit() > 0L
                    ? ctx.groupModel().userQueueLimit()
                    : groupDefaultQueue;

            AcquireCommand cmd = new AcquireCommand(
                    ctx.requestId(),
                    ctx.user().userId(),
                    ctx.user().groupId(),
                    ctx.model().modelId(),
                    estTokens,
                    userConcLimit,
                    ctx.model().totalConcurrency(),
                    ctx.groupModel().capacityPercent(),
                    ctx.groupModel().groupRpm(),
                    ctx.groupModel().groupTpm(),
                    userQueueLimit,
                    maxWaitSec,
                    resolveSelfIngressUrl()
            );

            // Register before acquire/enqueue so grant callbacks never miss an enqueued request
            pendingRequestRegistry.register(pr);
            AcquireDecision decision;
            try {
                decision = rateLimiterFacade.acquireOrEnqueueWithPublish(
                        cmd,
                        ctx.model().modelCode(),
                        ctx.groupModel().groupName()
                );
            } catch (Throwable t) {
                pendingRequestRegistry.remove(pr.requestId());
                throw t;
            }

            switch (decision.decision()) {
                case "DIRECT_GRANTED" -> {
                    pr.forceRunningDirect();
                    ChatStreamSession session = newSession(ctx, pr, bodyMap, reasoningEffort, inputEst, false, 0L, null);
                    pr.setStartUpstreamCallback(session::startUpstream);
                    session.startUpstream();
                }
                case "REJECT_SINGLE_OVER_TPM" -> {
                    pendingRequestRegistry.remove(pr.requestId());
                    deliverAsyncRejected(ctx, pr, 429, GatewayErrorCodes.SINGLE_REQUEST_OVER_TPM,
                            "Estimated request tokens exceed group TPM limit.",
                            "single_request_over_tpm", "none", "failed", null);
                }
                case "REJECT_QUEUE_FULL" -> {
                    pendingRequestRegistry.remove(pr.requestId());
                    deliverAsyncRejected(ctx, pr, 429, GatewayErrorCodes.QUEUE_FULL,
                            "User wait queue limit exceeded.",
                            "queue_full", "none", "failed", null);
                }
                case "ENQUEUED" -> {
                    String trig = decision.triggerCondition();
                    pr.setStartUpstreamCallback(() -> {
                        long waitMs = Math.max(0L, System.currentTimeMillis() - pr.enqueuedAtMs());
                        ChatStreamSession session = newSession(ctx, pr, bodyMap, reasoningEffort, inputEst, true, waitMs, trig);
                        session.startUpstream();
                    });
                    pr.setQueueTerminationCallbacks(
                            () -> cancelQueuedRequestAsync(ctx, pr, trig, false),
                            () -> cancelQueuedRequestAsync(ctx, pr, trig, true)
                    );
                    startQueuedLifecycleTimers(ctx, pr);
                }
                default -> {
                    pendingRequestRegistry.remove(pr.requestId());
                    throw new IllegalStateException("Unexpected acquire decision: " + decision.decision());
                }
            }
        } catch (Throwable t) {
            pendingRequestRegistry.remove(pr.requestId());
            if (DependencyExceptions.isDependencyUnavailable(t)) {
                log.error("Dependency unavailable during async admission for requestId={}", pr.requestId(), t);
                deliverAsyncRejected(ctx, pr, 503, GatewayErrorCodes.DEPENDENCY_UNAVAILABLE, DEP_UNAVAILABLE_MSG,
                        "dependency_unavailable", "none", "failed", t);
            } else {
                log.error("Unhandled internal error during async admission for requestId={}", pr.requestId(), t);
                deliverAsyncRejected(ctx, pr, 500, GatewayErrorCodes.INTERNAL_ERROR, "Internal server error.",
                        "internal_error", "none", "failed", t);
            }
        }
    }

    private void startQueuedLifecycleTimers(PrecheckedContext ctx, PendingRequest pr) {
        if (pr.currentState() != PendingRequest.LocalState.QUEUED) {
            return;
        }
        if (pr.stream()) {
            long hbIntervalSec = Math.max(1L, properties.ratelimiter().queueHeartbeatIntervalSeconds());
            pr.setQueueHeartbeatFuture(queueHeartbeatScheduler.scheduleAtFixedRate(() -> {
                if (pr.currentState() != PendingRequest.LocalState.QUEUED) {
                    return;
                }
                boolean writeFailed = false;
                synchronized (pr.writeLock()) {
                    if (pr.currentState() != PendingRequest.LocalState.QUEUED || pr.isStreamEnded()) {
                        return;
                    }
                    try {
                        pr.markHeadersCommitted();
                        pr.emitter().send(SseEmitter.event().comment(" keepalive"));
                    } catch (Exception ex) {
                        writeFailed = true;
                    }
                }
                if (writeFailed) {
                    admissionExecutor.execute(() -> pr.triggerQueuedCancel());
                }
            }, 0L, hbIntervalSec, TimeUnit.SECONDS));

            pr.emitter().onCompletion(() -> {
                if (pr.currentState() == PendingRequest.LocalState.QUEUED) {
                    admissionExecutor.execute(pr::triggerQueuedCancel);
                }
            });
            pr.emitter().onError(err -> {
                if (pr.currentState() == PendingRequest.LocalState.QUEUED) {
                    admissionExecutor.execute(pr::triggerQueuedCancel);
                }
            });
            pr.emitter().onTimeout(() -> {
                if (pr.currentState() == PendingRequest.LocalState.QUEUED) {
                    admissionExecutor.execute(pr::triggerQueuedTimeout);
                }
            });
        }

        long delayMs = Math.max(1L, pr.deadlineMs() - System.currentTimeMillis());
        pr.setQueueDeadlineFuture(queueHeartbeatScheduler.schedule(
                () -> admissionExecutor.execute(pr::triggerQueuedTimeout),
                delayMs,
                TimeUnit.MILLISECONDS
        ));
    }

    public void cancelQueuedRequestAsync(
            PrecheckedContext ctx,
            PendingRequest pr,
            String triggerCondition,
            boolean timeout
    ) {
        if (!pr.markQueueCancelledOrTimedOut(timeout)) {
            return;
        }
        pr.cancelQueueTimers();
        long waitMs = Math.max(0L, System.currentTimeMillis() - pr.enqueuedAtMs());

        try {
            CancelResult res = rateLimiterFacade.cancelTicket(
                    pr.requestId(),
                    timeout ? "TIMED_OUT" : "CANCELLED"
            );
            if ("ALREADY_GRANTED".equals(res.code()) && !"MISSING".equals(res.state())) {
                try {
                    rateLimiterFacade.releaseAndSettle(pr.lease(), 0L);
                } catch (Exception ex) {
                    log.error("Failed rollback ALREADY_GRANTED short lease for request {}", pr.requestId(), ex);
                }
            }
        } catch (Exception ex) {
            log.warn("cancelTicket failed during queue cleanup for request {}", pr.requestId(), ex);
        }

        if (timeout) {
            if (pr.stream()) {
                synchronized (pr.writeLock()) {
                    if (pr.markStreamEnded()) {
                        try {
                            String errJson = objectMapper.writeValueAsString(
                                    ApiErrorResponse.of(GatewayErrorCodes.QUEUE_TIMEOUT, QUEUE_TIMEOUT_MSG));
                            pr.markHeadersCommitted();
                            pr.emitter().send(SseEmitter.event().data(errJson));
                            pr.emitter().complete();
                        } catch (Exception ex) {
                            log.debug("Failed sending 200004 SSE timeout frame for {}", pr.requestId());
                        }
                    }
                }
            } else {
                pr.deferred().setResult(jsonResponse(429, ApiErrorResponse.of(
                        GatewayErrorCodes.QUEUE_TIMEOUT, QUEUE_TIMEOUT_MSG)));
            }
            writeFinalTerminalOnce(ctx, pr, "rejected", "queue_timeout", triggerCondition, "failed", waitMs);
        } else {
            if (pr.stream()) {
                synchronized (pr.writeLock()) {
                    if (pr.markStreamEnded()) {
                        try {
                            pr.emitter().complete();
                        } catch (Exception ignored) {
                        }
                    }
                }
            }
            writeFinalTerminalOnce(ctx, pr, "caller_cancelled", null, triggerCondition, "excluded", waitMs);
        }
        pendingRequestRegistry.markFinished(pr);
    }

    private ChatStreamSession newSession(
            PrecheckedContext ctx,
            PendingRequest pr,
            Map<String, Object> bodyMap,
            String reasoningEffort,
            long inputEst,
            boolean queuedFlow,
            long queueWaitMs,
            String triggerCondition
    ) {
        return new ChatStreamSession(
                pr,
                ctx.snapshot(),
                ctx.identity(),
                ctx.user(),
                ctx.model(),
                ctx.groupModel(),
                properties.instance().id(),
                bodyMap,
                reasoningEffort,
                inputEst,
                queuedFlow,
                ctx.arriveAtMs(),
                ctx.arriveTime(),
                queueWaitMs,
                triggerCondition,
                upstreamHttpClient,
                upstreamRequestFactory,
                upstreamIoExecutor,
                streamWriterExecutor,
                quotaSyncExecutor,
                queueHeartbeatScheduler,
                rateLimiterFacade,
                tokenEstimator,
                quotaSyncProducer,
                usageRecordWriter,
                reporter,
                pendingRequestRegistry,
                objectMapper
        );
    }

    private void deliverInsufficientQuota(
            PrecheckedContext ctx,
            PendingRequest pr,
            java.math.BigDecimal remainingQuotaUsd,
            String resetTime
    ) {
        ApiErrorResponse body = ApiErrorResponse.insufficientQuota(
                GatewayErrorCodes.INSUFFICIENT_QUOTA,
                "User spending quota exceeded.",
                remainingQuotaUsd,
                resetTime
        );
        writeFinalTerminalOnce(ctx, pr, "rejected", "insufficient_quota", null, "excluded", 0L);
        if (!pr.stream()) {
            pr.deferred().setResult(jsonResponse(403, body));
            return;
        }
        if (!pr.isHeadersCommitted()) {
            pr.markStreamEnded();
            pr.emitter().completeWithError(new BizException(
                    403, GatewayErrorCodes.INSUFFICIENT_QUOTA, "User spending quota exceeded.",
                    remainingQuotaUsd, resetTime
            ));
            return;
        }
        synchronized (pr.writeLock()) {
            if (pr.markStreamEnded()) {
                try {
                    pr.emitter().send(SseEmitter.event().data(objectMapper.writeValueAsString(body)));
                    pr.emitter().complete();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void deliverAsyncRejected(
            PrecheckedContext ctx,
            PendingRequest pr,
            int httpStatus,
            String code,
            String message,
            String rejectReason,
            String triggerCondition,
            String outcomeClass,
            Throwable originalThrowable
    ) {
        String dbTrigger = "none".equals(triggerCondition) ? null : triggerCondition;
        writeFinalTerminalOnce(ctx, pr, "rejected", rejectReason, dbTrigger, outcomeClass, 0L);
        ApiErrorResponse body = ApiErrorResponse.of(code, message);
        if (!pr.stream()) {
            pr.deferred().setResult(jsonResponse(httpStatus, body));
            return;
        }
        if (!pr.isHeadersCommitted()) {
            pr.markStreamEnded();
            if (originalThrowable != null) {
                pr.emitter().completeWithError(originalThrowable);
            } else {
                pr.emitter().completeWithError(new BizException(httpStatus, code, message));
            }
            return;
        }
        synchronized (pr.writeLock()) {
            if (pr.markStreamEnded()) {
                try {
                    pr.emitter().send(SseEmitter.event().data(objectMapper.writeValueAsString(body)));
                    pr.emitter().complete();
                } catch (Exception ignored) {
                }
            }
        }
    }

    private void writeFinalTerminalOnce(
            PrecheckedContext ctx,
            PendingRequest pr,
            String disposition,
            String rejectReason,
            String triggerCondition,
            String outcomeClass,
            long queueWaitMs
    ) {
        if (!pr.claimBillingOnce()) {
            return;
        }
        UsageRecordRow row = new UsageRecordRow();
        row.setRequestId(pr.requestId());
        row.setApiKeyId(ctx.identity().apiKeyId());
        row.setUserId(ctx.user().userId());
        row.setGroupId(ctx.user().groupId());
        row.setProviderId(ctx.model().providerId());
        row.setModelId(ctx.model().modelId());
        row.setModelCode(ctx.model().modelCode());
        row.setReasoningEffort(pr.reasoningEffort());
        row.setCreateTime(ctx.arriveTime());
        row.setFinishTime(LocalDateTime.now(SHANGHAI));
        row.setDisposition(disposition);
        row.setRejectReason(rejectReason);
        row.setTriggerCondition(triggerCondition);
        row.setQueueWaitMs(queueWaitMs);
        row.setExecDurationMs(0L);
        row.setInputTokens(0L);
        row.setCachedInputTokens(0L);
        row.setOutputTokens(0L);
        row.setCostUsd(TokenSettlementMath.ZERO_USD);
        row.setUpstreamStopped(null);
        row.setIsSuccess(0);
        row.setInstanceId(properties.instance().id());
        usageRecordWriter.enqueue(row);

        reporter.recordRequest(new RequestMetricEvent(
                ctx.model().modelCode(),
                ctx.groupModel().groupName(),
                ctx.model().providerName(),
                disposition,
                rejectReason == null ? "none" : rejectReason,
                triggerCondition == null ? "none" : triggerCondition,
                outcomeClass,
                queueWaitMs,
                0L,
                false
        ));
    }

    private void recordExcludedReject(
            String requestId,
            Long apiKeyId,
            Long userId,
            Long groupId,
            Long providerId,
            Long modelId,
            String modelCode,
            String reasoningEffort,
            LocalDateTime arriveTime,
            String rejectReason
    ) {
        UsageRecordRow row = new UsageRecordRow();
        row.setRequestId(requestId);
        row.setApiKeyId(apiKeyId);
        row.setUserId(userId);
        row.setGroupId(groupId);
        row.setProviderId(providerId);
        row.setModelId(modelId);
        row.setModelCode(modelCode == null ? "" : modelCode);
        row.setReasoningEffort(reasoningEffort);
        row.setCreateTime(arriveTime);
        row.setFinishTime(LocalDateTime.now(SHANGHAI));
        row.setDisposition("rejected");
        row.setRejectReason(rejectReason);
        row.setTriggerCondition(null);
        row.setQueueWaitMs(0L);
        row.setExecDurationMs(0L);
        row.setInputTokens(0L);
        row.setCachedInputTokens(0L);
        row.setOutputTokens(0L);
        row.setCostUsd(TokenSettlementMath.ZERO_USD);
        row.setUpstreamStopped(null);
        row.setIsSuccess(0);
        row.setInstanceId(properties.instance().id());
        usageRecordWriter.enqueue(row);

        reporter.recordRequest(new RequestMetricEvent(
                modelCode == null || modelCode.isBlank() ? "unknown" : modelCode,
                "unknown",
                "unknown",
                "rejected",
                rejectReason,
                "none",
                "excluded",
                0L,
                0L,
                false
        ));
    }

    private KeyIdentity authenticateKey(String authorizationHeader, GatewayConfigSnapshot snap) {
        if (authorizationHeader == null || !authorizationHeader.startsWith("Bearer ")) {
            throw new BizException(401, GatewayErrorCodes.INVALID_API_KEY, "Missing or malformed Authorization header.");
        }
        String plain = authorizationHeader.substring(7).trim();
        if (plain.isEmpty()) {
            throw new BizException(401, GatewayErrorCodes.INVALID_API_KEY, "Missing API key.");
        }
        String hash = sha256Hex(plain);
        KeyIdentity identity = snap.byKeyHash().get(hash);
        if (identity == null || !"active".equals(identity.keyStatus())) {
            throw new BizException(401, GatewayErrorCodes.INVALID_API_KEY, "Invalid or disabled API key.");
        }
        return identity;
    }

    private ResponseEntity<String> jsonResponse(int status, ApiErrorResponse body) {
        try {
            return ResponseEntity.status(status)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(objectMapper.writeValueAsString(body));
        } catch (Exception ex) {
            return ResponseEntity.status(status).contentType(MediaType.APPLICATION_JSON)
                    .body("{\"error\":{\"code\":\"" + body.error().code() + "\",\"message\":\""
                            + body.error().message() + "\"}}");
        }
    }

    private String resolveSelfIngressUrl() {
        String configured = properties.instance().ingressUrl();
        if (configured != null && !configured.isBlank()) {
            return configured.trim();
        }
        return "http://127.0.0.1:8080";
    }

    public static String sha256Hex(String value) {
        try {
            MessageDigest md = MessageDigest.getInstance("SHA-256");
            return HexFormat.of().formatHex(md.digest(value.getBytes(StandardCharsets.UTF_8)));
        } catch (Exception ex) {
            throw new IllegalStateException("SHA-256 unavailable", ex);
        }
    }

    public record PrecheckedContext(
            String requestId,
            GatewayConfigSnapshot snapshot,
            KeyIdentity identity,
            UserIdentity user,
            ModelPolicy model,
            GroupModelPolicy groupModel,
            long arriveAtMs,
            LocalDateTime arriveTime
    ) {}
}
