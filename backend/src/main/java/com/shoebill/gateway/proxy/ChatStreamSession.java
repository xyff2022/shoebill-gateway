package com.shoebill.gateway.proxy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.shoebill.gateway.config.GatewayErrorCodes;
import com.shoebill.gateway.mapper.entity.UsageRecordRow;
import com.shoebill.gateway.quota.QuotaSyncProducer;
import com.shoebill.gateway.records.UsageRecordWriter;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.GroupModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.KeyIdentity;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.ModelPolicy;
import com.shoebill.gateway.snapshot.GatewayConfigSnapshot.UserIdentity;
import com.shoebill.gateway.web.ApiErrorResponse;
import com.shoebill.ratelimiter.QuotaCommand;
import com.shoebill.ratelimiter.QuotaResult;
import com.shoebill.ratelimiter.RateLimiterFacade;
import com.shoebill.reporter.RequestMetricEvent;
import com.shoebill.reporter.ShoebillReporter;
import java.math.BigDecimal;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

public class ChatStreamSession implements SseLineSubscriber.StreamEventSink {

    private static final Logger log = LoggerFactory.getLogger(ChatStreamSession.class);
    private static final ZoneId SHANGHAI = ZoneId.of("Asia/Shanghai");

    private final PendingRequest pr;
    private final GatewayConfigSnapshot snapshot;
    private final KeyIdentity identity;
    private final UserIdentity user;
    private final ModelPolicy model;
    private final GroupModelPolicy groupModel;
    private final String instanceId;
    private final Map<String, Object> requestBody;
    private final String reasoningEffort;
    private final long estimatedInputTokens;
    private final boolean queuedFlow;
    private final long arriveAtMs;
    private final LocalDateTime arriveTime;
    private final long queueWaitMs;
    private final String triggerCondition;

    private final HttpClient upstreamHttpClient;
    private final UpstreamRequestFactory upstreamRequestFactory;
    private final ExecutorService upstreamIoExecutor;
    private final ExecutorService streamWriterExecutor;
    private final ExecutorService quotaSyncExecutor;
    private final ScheduledExecutorService scheduler;
    private final RateLimiterFacade rateLimiterFacade;
    private final TokenEstimator tokenEstimator;
    private final QuotaSyncProducer quotaSyncProducer;
    private final UsageRecordWriter usageRecordWriter;
    private final ShoebillReporter reporter;
    private final PendingRequestRegistry pendingRequestRegistry;
    private final ObjectMapper objectMapper;

    private final AtomicBoolean callerFinished = new AtomicBoolean(false);
    private final AtomicBoolean leaseReleased = new AtomicBoolean(false);
    private final AtomicBoolean detachMode = new AtomicBoolean(false);
    private final AtomicBoolean forceStopped = new AtomicBoolean(false);
    private final AtomicBoolean upstreamStarted = new AtomicBoolean(false);
    private final AtomicLong outputUtf8Bytes = new AtomicLong(0L);
    private final ConcurrentLinkedQueue<Runnable> writeQueue = new ConcurrentLinkedQueue<>();
    private final AtomicBoolean writeDraining = new AtomicBoolean(false);

    private volatile SseLineSubscriber subscriber;
    private volatile long execStartedAtMs;
    private volatile TokenSettlementMath.ParsedUsage lastUsage;
    private volatile String finalDisposition;
    private volatile String finalRejectReason;
    private volatile Integer finalUpstreamStopped;
    private volatile boolean finalIsSuccess;
    private volatile String finalOutcomeClass = "failed";

    public ChatStreamSession(
            PendingRequest pr,
            GatewayConfigSnapshot snapshot,
            KeyIdentity identity,
            UserIdentity user,
            ModelPolicy model,
            GroupModelPolicy groupModel,
            String instanceId,
            Map<String, Object> requestBody,
            String reasoningEffort,
            long estimatedInputTokens,
            boolean queuedFlow,
            long arriveAtMs,
            LocalDateTime arriveTime,
            long queueWaitMs,
            String triggerCondition,
            HttpClient upstreamHttpClient,
            UpstreamRequestFactory upstreamRequestFactory,
            ExecutorService upstreamIoExecutor,
            ExecutorService streamWriterExecutor,
            ExecutorService quotaSyncExecutor,
            ScheduledExecutorService scheduler,
            RateLimiterFacade rateLimiterFacade,
            TokenEstimator tokenEstimator,
            QuotaSyncProducer quotaSyncProducer,
            UsageRecordWriter usageRecordWriter,
            ShoebillReporter reporter,
            PendingRequestRegistry pendingRequestRegistry,
            ObjectMapper objectMapper
    ) {
        this.pr = pr;
        this.snapshot = snapshot;
        this.identity = identity;
        this.user = user;
        this.model = model;
        this.groupModel = groupModel;
        this.instanceId = instanceId;
        this.requestBody = requestBody;
        this.reasoningEffort = reasoningEffort;
        this.estimatedInputTokens = estimatedInputTokens;
        this.queuedFlow = queuedFlow;
        this.arriveAtMs = arriveAtMs;
        this.arriveTime = arriveTime;
        this.queueWaitMs = queueWaitMs;
        this.triggerCondition = queuedFlow ? triggerCondition : null;
        this.finalDisposition = queuedFlow ? "queued_allow" : "direct_allow";
        this.upstreamHttpClient = upstreamHttpClient;
        this.upstreamRequestFactory = upstreamRequestFactory;
        this.upstreamIoExecutor = upstreamIoExecutor;
        this.streamWriterExecutor = streamWriterExecutor;
        this.quotaSyncExecutor = quotaSyncExecutor;
        this.scheduler = scheduler;
        this.rateLimiterFacade = rateLimiterFacade;
        this.tokenEstimator = tokenEstimator;
        this.quotaSyncProducer = quotaSyncProducer;
        this.usageRecordWriter = usageRecordWriter;
        this.reporter = reporter;
        this.pendingRequestRegistry = pendingRequestRegistry;
        this.objectMapper = objectMapper;
    }

    public void startUpstream() {
        this.execStartedAtMs = System.currentTimeMillis();
        pr.setShutdownAbortCallback(this::abortOnShutdown);
        rateLimiterFacade.registerFormalLease(pr.lease());

        HttpRequest httpRequest = upstreamRequestFactory.buildChatCompletionRequest(model, requestBody, pr.stream());
        if (httpRequest == null) {
            completeBeforeStreamFailure(502, GatewayErrorCodes.UPSTREAM_ERROR, "upstream_error",
                    "No active upstream API key configured for provider.");
            return;
        }

        long maxExecSec = model.maxExecSeconds() > 0L ? model.maxExecSeconds() : snapshot.defaultMaxExecSeconds();
        pr.setExecTimeoutFuture(scheduler.schedule(
                () -> cancelByCallerOrTimeout(true),
                Math.max(1L, maxExecSec),
                TimeUnit.SECONDS
        ));

        upstreamStarted.set(true);
        if (pr.stream()) {
            SseLineSubscriber sub = new SseLineSubscriber(this);
            this.subscriber = sub;
            HttpResponse.BodyHandler<Void> bodyHandler = responseInfo -> {
                int statusCode = responseInfo.statusCode();
                sub.onUpstreamHeaders(statusCode);
                if (statusCode >= 400) {
                    return HttpResponse.BodySubscribers.discarding();
                }
                return HttpResponse.BodySubscribers.fromLineSubscriber(sub);
            };
            CompletableFuture<HttpResponse<Void>> future = upstreamHttpClient.sendAsync(
                    httpRequest,
                    bodyHandler
            );
            pr.setUpstreamStreamFuture(future);
            future.exceptionally(ex -> {
                if (!callerFinished.get() && !detachMode.get() && !forceStopped.get()) {
                    onUpstreamStreamError(ex);
                }
                return null;
            });
        } else {
            CompletableFuture<HttpResponse<String>> future = upstreamHttpClient.sendAsync(
                    httpRequest,
                    HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8)
            );
            pr.setUpstreamUnaryFuture(future);
            future.thenAccept(this::onNonStreamResponse)
                    .exceptionally(ex -> {
                        if (!forceStopped.get() && (!callerFinished.get() || detachMode.get())) {
                            onNonStreamError(ex);
                        }
                        return null;
                    });
        }
    }

    @Override
    public void onUpstreamHttpError(int statusCode) {
        if (statusCode == 429) {
            handleUpstream429();
            deliverErrorToCaller(429, GatewayErrorCodes.UPSTREAM_429, "Upstream provider rate limit exceeded.");
        } else {
            markRejectedFailure("upstream_error");
            deliverErrorToCaller(502, GatewayErrorCodes.UPSTREAM_ERROR, "Upstream provider returned an error.");
        }
        settleAndReleaseNow();
    }

    @Override
    public void onUpstreamSseData(String payload) {
        if (payload == null) {
            return;
        }
        String trimmed = payload.trim();
        if ("[DONE]".equals(trimmed)) {
            if (!detachMode.get() && callerFinished.compareAndSet(false, true)) {
                finalDisposition = queuedFlow ? "queued_allow" : "direct_allow";
                finalRejectReason = null;
                finalIsSuccess = true;
                finalOutcomeClass = "upstream_ok";
                pr.markFinishedOnce();
                enqueueWrite(() -> {
                    synchronized (pr.writeLock()) {
                        if (pr.markStreamEnded()) {
                            try {
                                pr.markHeadersCommitted();
                                pr.emitter().send(SseEmitter.event().data("[DONE]"));
                                pr.emitter().complete();
                            } catch (Exception ex) {
                                log.debug("SSE complete write failed for request {}", pr.requestId(), ex);
                            }
                        }
                    }
                });
            } else if (detachMode.get()) {
                finalUpstreamStopped = 0;
            }
            settleAndReleaseNow();
            return;
        }

        inspectChunkForUsageAndBytes(payload);

        if (detachMode.get() || callerFinished.get()) {
            return;
        }
        enqueueWrite(() -> {
            synchronized (pr.writeLock()) {
                if (pr.isStreamEnded() || detachMode.get()) {
                    return;
                }
                try {
                    pr.markHeadersCommitted();
                    pr.emitter().send(SseEmitter.event().data(payload));
                } catch (Exception ex) {
                    log.debug("Client SSE write failed during stream for request {}", pr.requestId());
                    streamWriterExecutor.execute(() -> cancelByCallerOrTimeout(false));
                }
            }
        });
    }

    @Override
    public void onUpstreamStreamError(Throwable error) {
        if (leaseReleased.get() || forceStopped.get()) {
            return;
        }
        if (detachMode.get()) {
            finalUpstreamStopped = 0;
            settleAndReleaseNow();
            return;
        }
        markRejectedFailure("upstream_error");
        deliverErrorToCaller(502, GatewayErrorCodes.UPSTREAM_ERROR, "Upstream stream interrupted unexpectedly.");
        settleAndReleaseNow();
    }

    @Override
    public void onUpstreamStreamComplete() {
        if (leaseReleased.get() || forceStopped.get()) {
            return;
        }
        if (detachMode.get()) {
            finalUpstreamStopped = 0;
            settleAndReleaseNow();
            return;
        }
        if (callerFinished.compareAndSet(false, true)) {
            finalDisposition = queuedFlow ? "queued_allow" : "direct_allow";
            finalRejectReason = null;
            finalIsSuccess = true;
            finalOutcomeClass = "upstream_ok";
            pr.markFinishedOnce();
            enqueueWrite(() -> {
                synchronized (pr.writeLock()) {
                    if (pr.markStreamEnded()) {
                        try {
                            pr.emitter().complete();
                        } catch (Exception ignored) {
                        }
                    }
                }
            });
        }
        settleAndReleaseNow();
    }

    public void cancelByCallerOrTimeout(boolean timeout) {
        if (leaseReleased.get()) {
            return;
        }
        if (!callerFinished.compareAndSet(false, true)) {
            return;
        }
        if (timeout) {
            finalDisposition = "exec_timeout";
            finalRejectReason = null;
            finalIsSuccess = false;
            finalOutcomeClass = "failed";
            deliverTimeoutToCaller();
        } else {
            finalDisposition = "caller_cancelled";
            finalRejectReason = null;
            finalIsSuccess = false;
            finalOutcomeClass = "excluded";
            closeCallerQuietly();
        }

        if (model.supportsCancel()) {
            forceStopped.set(true);
            finalUpstreamStopped = 1;
            if (subscriber != null) {
                subscriber.cancelSubscription();
            }
            pr.cancelUpstreamFutures();
            settleAndReleaseNow();
        } else {
            detachMode.set(true);
            long hardCapSec = Math.max(1L, snapshot.nonCancellableHardCapSeconds());
            pr.setHardCapFuture(scheduler.schedule(() -> {
                if (!leaseReleased.get()) {
                    forceStopped.set(true);
                    finalUpstreamStopped = 1;
                    if (subscriber != null) {
                        subscriber.cancelSubscription();
                    }
                    pr.cancelUpstreamFutures();
                    settleAndReleaseNow();
                }
            }, hardCapSec, TimeUnit.SECONDS));
        }
    }

    public void abortOnShutdown(boolean forceStop) {
        if (leaseReleased.get()) {
            return;
        }
        if (callerFinished.compareAndSet(false, true)) {
            finalDisposition = "caller_cancelled";
            finalRejectReason = null;
            finalIsSuccess = false;
            finalOutcomeClass = "excluded";
            closeCallerQuietly();
        }
        if (forceStop || model.supportsCancel()) {
            forceStopped.set(true);
            finalUpstreamStopped = 1;
            if (subscriber != null) {
                subscriber.cancelSubscription();
            }
            pr.cancelUpstreamFutures();
            settleAndReleaseNow();
        }
    }

    private void onNonStreamResponse(HttpResponse<String> resp) {
        if (forceStopped.get()) {
            return;
        }
        int status = resp.statusCode();
        String body = resp.body() == null ? "" : resp.body();

        if (status == 429) {
            handleUpstream429();
            if (!detachMode.get()) {
                deliverErrorToCaller(429, GatewayErrorCodes.UPSTREAM_429, "Upstream provider rate limit exceeded.");
            } else {
                finalUpstreamStopped = 0;
            }
            settleAndReleaseNow();
            return;
        }
        if (status >= 400) {
            if (!detachMode.get()) {
                markRejectedFailure("upstream_error");
                deliverErrorToCaller(502, GatewayErrorCodes.UPSTREAM_ERROR, "Upstream provider returned an error.");
            } else {
                finalUpstreamStopped = 0;
            }
            settleAndReleaseNow();
            return;
        }

        inspectNonStreamBody(body);
        if (detachMode.get()) {
            finalUpstreamStopped = 0;
            settleAndReleaseNow();
            return;
        }
        if (callerFinished.compareAndSet(false, true)) {
            finalDisposition = queuedFlow ? "queued_allow" : "direct_allow";
            finalRejectReason = null;
            finalIsSuccess = true;
            finalOutcomeClass = "upstream_ok";
            pr.markFinishedOnce();
            pr.deferred().setResult(ResponseEntity.status(status)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body));
        }
        settleAndReleaseNow();
    }

    private void onNonStreamError(Throwable error) {
        if (leaseReleased.get() || forceStopped.get()) {
            return;
        }
        if (detachMode.get()) {
            finalUpstreamStopped = 0;
            settleAndReleaseNow();
            return;
        }
        markRejectedFailure("upstream_error");
        deliverErrorToCaller(502, GatewayErrorCodes.UPSTREAM_ERROR, "Upstream request failed.");
        settleAndReleaseNow();
    }

    private void completeBeforeStreamFailure(int httpStatus, String code, String rejectReason, String message) {
        markRejectedFailure(rejectReason);
        deliverErrorToCaller(httpStatus, code, message);
        settleAndReleaseNow();
    }

    private void handleUpstream429() {
        markRejectedFailure("upstream_429");
        try {
            rateLimiterFacade.reportUpstream429(model.modelId());
        } catch (Exception ex) {
            log.warn("Failed reporting upstream 429 downscale for modelId={}", model.modelId(), ex);
        }
        reporter.recordUpstream429(model.modelCode(), model.providerName());
    }

    private void markRejectedFailure(String rejectReason) {
        if (!detachMode.get()) {
            finalDisposition = "rejected";
            finalRejectReason = rejectReason;
            finalIsSuccess = false;
            finalOutcomeClass = "failed";
        }
    }

    private void deliverTimeoutToCaller() {
        if (!pr.stream()) {
            pr.markFinishedOnce();
            pr.deferred().setResult(jsonErrorResponse(504, GatewayErrorCodes.EXEC_TIMEOUT, "Model execution timed out."));
            return;
        }
        if (!pr.isHeadersCommitted()) {
            pr.markFinishedOnce();
            pr.markStreamEnded();
            pr.emitter().completeWithError(new com.shoebill.gateway.web.BizException(
                    504, GatewayErrorCodes.EXEC_TIMEOUT, "Model execution timed out."
            ));
            return;
        }
        writeSseErrorAndComplete(GatewayErrorCodes.EXEC_TIMEOUT, "Model execution timed out.");
    }

    private void deliverErrorToCaller(int httpStatus, String code, String message) {
        if (!callerFinished.compareAndSet(false, true)) {
            return;
        }
        pr.markFinishedOnce();
        if (!pr.stream()) {
            pr.deferred().setResult(jsonErrorResponse(httpStatus, code, message));
            return;
        }
        if (!pr.isHeadersCommitted()) {
            pr.markStreamEnded();
            pr.emitter().completeWithError(new com.shoebill.gateway.web.BizException(httpStatus, code, message));
            return;
        }
        writeSseErrorAndComplete(code, message);
    }

    private void closeCallerQuietly() {
        if (!pr.stream()) {
            return;
        }
        enqueueWrite(() -> {
            synchronized (pr.writeLock()) {
                if (pr.markStreamEnded()) {
                    try {
                        pr.emitter().complete();
                    } catch (Exception ignored) {
                    }
                }
            }
        });
    }

    private void writeSseErrorAndComplete(String code, String message) {
        enqueueWrite(() -> {
            synchronized (pr.writeLock()) {
                if (!pr.markStreamEnded()) {
                    return;
                }
                try {
                    String errJson = objectMapper.writeValueAsString(ApiErrorResponse.of(code, message));
                    pr.markHeadersCommitted();
                    pr.emitter().send(SseEmitter.event().data(errJson));
                    pr.emitter().complete();
                } catch (Exception ex) {
                    log.debug("Failed sending SSE error frame {} for request {}", code, pr.requestId());
                }
            }
        });
    }

    private void enqueueWrite(Runnable task) {
        writeQueue.offer(task);
        scheduleWriteDrain();
    }

    private void scheduleWriteDrain() {
        if (!writeDraining.compareAndSet(false, true)) {
            return;
        }
        streamWriterExecutor.execute(this::drainWriteQueue);
    }

    private void drainWriteQueue() {
        try {
            Runnable next;
            while ((next = writeQueue.poll()) != null) {
                try {
                    next.run();
                } catch (Exception ex) {
                    log.debug("SSE write task failed for request {}", pr.requestId(), ex);
                }
            }
        } finally {
            writeDraining.set(false);
            if (!writeQueue.isEmpty()) {
                scheduleWriteDrain();
            }
        }
    }

    private ResponseEntity<String> jsonErrorResponse(int httpStatus, String code, String message) {
        try {
            String json = objectMapper.writeValueAsString(ApiErrorResponse.of(code, message));
            return ResponseEntity.status(httpStatus).contentType(MediaType.APPLICATION_JSON).body(json);
        } catch (Exception ex) {
            return ResponseEntity.status(httpStatus).contentType(MediaType.APPLICATION_JSON)
                    .body("{\"error\":{\"code\":\"" + code + "\",\"message\":\"" + message + "\"}}");
        }
    }

    private void inspectChunkForUsageAndBytes(String payload) {
        try {
            JsonNode root = objectMapper.readTree(payload);
            JsonNode usage = root.get("usage");
            if (usage != null && usage.isObject()) {
                this.lastUsage = TokenSettlementMath.parseUsage(usage, estimatedInputTokens);
            }
            JsonNode choices = root.get("choices");
            if (choices != null && choices.isArray() && !choices.isEmpty()) {
                JsonNode delta = choices.get(0).get("delta");
                if (delta != null && delta.isObject()) {
                    addTextBytes(delta.get("content"));
                    addTextBytes(delta.get("reasoning_content"));
                    JsonNode toolCalls = delta.get("tool_calls");
                    if (toolCalls != null && !toolCalls.isNull()) {
                        outputUtf8Bytes.addAndGet(toolCalls.toString().getBytes(StandardCharsets.UTF_8).length);
                    }
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void inspectNonStreamBody(String body) {
        try {
            JsonNode root = objectMapper.readTree(body);
            JsonNode usage = root.get("usage");
            if (usage != null && usage.isObject()) {
                this.lastUsage = TokenSettlementMath.parseUsage(usage, estimatedInputTokens);
            }
            JsonNode choices = root.get("choices");
            if (choices != null && choices.isArray() && !choices.isEmpty()) {
                JsonNode msg = choices.get(0).get("message");
                if (msg != null && msg.isObject()) {
                    addTextBytes(msg.get("content"));
                    addTextBytes(msg.get("reasoning_content"));
                }
            }
        } catch (Exception ignored) {
        }
    }

    private void addTextBytes(JsonNode node) {
        if (node != null && node.isTextual()) {
            String s = node.asText();
            if (!s.isEmpty()) {
                outputUtf8Bytes.addAndGet(s.getBytes(StandardCharsets.UTF_8).length);
            }
        }
    }

    private void settleAndReleaseNow() {
        if (!leaseReleased.compareAndSet(false, true)) {
            return;
        }
        pr.cancelExecTimers();
        long endMs = System.currentTimeMillis();
        long execMs = execStartedAtMs > 0L ? Math.max(0L, endMs - execStartedAtMs) : 0L;

        TokenSettlementMath.ParsedUsage usage = this.lastUsage;
        long actualInput;
        long actualCachedInput;
        long actualOutput;
        long tpmActual;
        BigDecimal costUsd;

        if (usage != null) {
            actualInput = usage.promptTokens();
            actualCachedInput = usage.cachedInputTokens();
            actualOutput = usage.completionTokens();
            long total = usage.totalTokens() > 0L ? usage.totalTokens() : (actualInput + actualOutput);
            boolean zeroOutputNonBillable = TokenSettlementMath.isZeroOutputNonBillable(finalDisposition, actualOutput);
            costUsd = TokenSettlementMath.calculateCostUsd(
                    usage,
                    model.inputPricePerMillion(),
                    model.cachedInputPricePerMillion(),
                    model.outputPricePerMillion(),
                    zeroOutputNonBillable
            );
            tpmActual = total;
        } else {
            long outBytes = outputUtf8Bytes.get();
            long outputEst = tokenEstimator.estimateBytesTokens(outBytes);
            actualInput = upstreamStarted.get() ? estimatedInputTokens : 0L;
            actualCachedInput = 0L;
            actualOutput = outputEst;
            if (!upstreamStarted.get()) {
                costUsd = TokenSettlementMath.ZERO_USD;
                tpmActual = 0L;
            } else if (outputEst == 0L && ("caller_cancelled".equals(finalDisposition)
                    || "exec_timeout".equals(finalDisposition)
                    || "rejected".equals(finalDisposition))) {
                costUsd = TokenSettlementMath.ZERO_USD;
                tpmActual = estimatedInputTokens;
            } else {
                TokenSettlementMath.ParsedUsage fallbackUsage = new TokenSettlementMath.ParsedUsage(
                        estimatedInputTokens, 0L, outputEst, estimatedInputTokens + outputEst);
                costUsd = TokenSettlementMath.calculateCostUsd(
                        fallbackUsage,
                        model.inputPricePerMillion(),
                        model.cachedInputPricePerMillion(),
                        model.outputPricePerMillion(),
                        false
                );
                tpmActual = estimatedInputTokens + outputEst;
            }
        }

        try {
            rateLimiterFacade.releaseAndSettle(pr.lease(), tpmActual);
        } catch (Exception ex) {
            log.error("Failed releaseAndSettle for request {}", pr.requestId(), ex);
            rateLimiterFacade.unregisterFormalLease(pr.requestId());
        }

        long costMicro = TokenSettlementMath.usdToMicro(costUsd);
        if (costMicro > 0L && user.quotaLimit() != null) {
            quotaSyncExecutor.execute(() -> deductUserQuota(costMicro));
        }

        LocalDateTime finishTime = LocalDateTime.now(SHANGHAI);
        UsageRecordRow row = new UsageRecordRow();
        row.setRequestId(pr.requestId());
        row.setApiKeyId(identity.apiKeyId());
        row.setUserId(user.userId());
        row.setGroupId(user.groupId());
        row.setProviderId(model.providerId());
        row.setModelId(model.modelId());
        row.setModelCode(model.modelCode());
        row.setReasoningEffort(reasoningEffort);
        row.setCreateTime(arriveTime);
        row.setFinishTime(finishTime);
        row.setDisposition(finalDisposition);
        row.setRejectReason(finalRejectReason);
        row.setTriggerCondition(triggerCondition);
        row.setQueueWaitMs(queueWaitMs);
        row.setExecDurationMs(execMs);
        row.setInputTokens(actualInput);
        row.setCachedInputTokens(actualCachedInput);
        row.setOutputTokens(actualOutput);
        row.setCostUsd(costUsd);
        row.setUpstreamStopped(finalUpstreamStopped);
        row.setIsSuccess(finalIsSuccess ? 1 : 0);
        row.setInstanceId(instanceId);
        usageRecordWriter.enqueue(row);

        reporter.recordRequest(new RequestMetricEvent(
                model.modelCode(),
                groupModel.groupName(),
                model.providerName(),
                finalDisposition,
                finalRejectReason == null ? "none" : finalRejectReason,
                triggerCondition == null ? "none" : triggerCondition,
                finalOutcomeClass,
                queueWaitMs,
                execMs,
                finalIsSuccess,
                costUsd
        ));

        pendingRequestRegistry.markFinished(pr);
    }

    private void deductUserQuota(long deductMicroUsd) {
        try {
            long periodMs = resolvePeriodMs(user.quotaPeriod());
            long initStartMs = user.quotaWindowStartTime() == null
                    ? System.currentTimeMillis()
                    : user.quotaWindowStartTime().atZone(SHANGHAI).toInstant().toEpochMilli();
            QuotaResult res = rateLimiterFacade.quota(new QuotaCommand(
                    "deduct",
                    user.userId(),
                    user.quotaLimit() == null ? -1L : TokenSettlementMath.usdToMicro(user.quotaLimit()),
                    periodMs,
                    initStartMs,
                    TokenSettlementMath.usdToMicro(user.quotaUsed()),
                    deductMicroUsd
            ));
            quotaSyncProducer.enqueueUserQuotaSync(
                    user.userId(), res.windowStartMs(), TokenSettlementMath.microToUsd(res.usedAfterMicro()));
        } catch (Exception ex) {
            log.error("Failed deducting quota for userId={} requestId={}", user.userId(), pr.requestId(), ex);
        }
    }

    public static long resolvePeriodMs(String quotaPeriod) {
        if ("5h".equals(quotaPeriod)) {
            return 18_000_000L;
        }
        if ("1w".equals(quotaPeriod)) {
            return 604_800_000L;
        }
        if ("1m".equals(quotaPeriod)) {
            return 2_592_000_000L;
        }
        return 0L;
    }
}
