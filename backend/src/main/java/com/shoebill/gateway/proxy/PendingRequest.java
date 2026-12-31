package com.shoebill.gateway.proxy;

import com.shoebill.ratelimiter.LeaseHandle;
import java.net.http.HttpResponse;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.springframework.http.ResponseEntity;
import org.springframework.web.context.request.async.DeferredResult;
import org.springframework.web.servlet.mvc.method.annotation.SseEmitter;

public class PendingRequest {

    public enum LocalState {
        QUEUED,
        RUNNING,
        CANCELLED,
        TIMED_OUT,
        FINISHED
    }

    private final String requestId;
    private final boolean stream;
    private final long enqueuedAtMs;
    private final long deadlineMs;
    private final LeaseHandle lease;
    private final String liteTopic;
    private final SseEmitter emitter;
    private final DeferredResult<ResponseEntity<String>> deferred;
    private final String reasoningEffort;
    private final Object writeLock = new Object();
    private final AtomicReference<LocalState> state = new AtomicReference<>(LocalState.QUEUED);
    private final AtomicBoolean billingFinalized = new AtomicBoolean(false);
    private final AtomicBoolean streamEnded = new AtomicBoolean(false);
    private final AtomicBoolean headersCommitted = new AtomicBoolean(false);

    private volatile ScheduledFuture<?> queueHeartbeatFuture;
    private volatile ScheduledFuture<?> queueDeadlineFuture;
    private volatile ScheduledFuture<?> execTimeoutFuture;
    private volatile ScheduledFuture<?> hardCapFuture;
    private volatile CompletableFuture<HttpResponse<Void>> upstreamStreamFuture;
    private volatile CompletableFuture<HttpResponse<String>> upstreamUnaryFuture;
    private volatile Runnable startUpstreamCallback;
    private volatile Runnable timeoutQueuedCallback;
    private volatile Runnable cancelQueuedCallback;
    private volatile java.util.function.Consumer<Boolean> shutdownAbortCallback;

    public PendingRequest(
            String requestId,
            boolean stream,
            long enqueuedAtMs,
            long deadlineMs,
            LeaseHandle lease,
            String liteTopic,
            SseEmitter emitter,
            DeferredResult<ResponseEntity<String>> deferred
    ) {
        this(requestId, stream, enqueuedAtMs, deadlineMs, lease, liteTopic, emitter, deferred, null);
    }

    public PendingRequest(
            String requestId,
            boolean stream,
            long enqueuedAtMs,
            long deadlineMs,
            LeaseHandle lease,
            String liteTopic,
            SseEmitter emitter,
            DeferredResult<ResponseEntity<String>> deferred,
            String reasoningEffort
    ) {
        this.requestId = requestId;
        this.stream = stream;
        this.enqueuedAtMs = enqueuedAtMs;
        this.deadlineMs = deadlineMs;
        this.lease = lease;
        this.liteTopic = liteTopic;
        this.emitter = emitter;
        this.deferred = deferred;
        this.reasoningEffort = reasoningEffort;
    }

    public String requestId() {
        return requestId;
    }

    public boolean stream() {
        return stream;
    }

    public long enqueuedAtMs() {
        return enqueuedAtMs;
    }

    public long deadlineMs() {
        return deadlineMs;
    }

    public LeaseHandle lease() {
        return lease;
    }

    public String liteTopic() {
        return liteTopic;
    }

    public SseEmitter emitter() {
        return emitter;
    }

    public DeferredResult<ResponseEntity<String>> deferred() {
        return deferred;
    }

    public String reasoningEffort() {
        return reasoningEffort;
    }

    public Object writeLock() {
        return writeLock;
    }

    public LocalState currentState() {
        return state.get();
    }

    public boolean isHeadersCommitted() {
        return headersCommitted.get();
    }

    public void markHeadersCommitted() {
        headersCommitted.set(true);
    }

    public boolean markStreamEnded() {
        return streamEnded.compareAndSet(false, true);
    }

    public boolean isStreamEnded() {
        return streamEnded.get();
    }

    public boolean tryTransitionToRunning() {
        if (System.currentTimeMillis() >= deadlineMs) {
            return false;
        }
        return state.compareAndSet(LocalState.QUEUED, LocalState.RUNNING);
    }

    public boolean forceRunningDirect() {
        return state.compareAndSet(LocalState.QUEUED, LocalState.RUNNING);
    }

    public boolean markQueueCancelledOrTimedOut(boolean timeout) {
        LocalState next = timeout ? LocalState.TIMED_OUT : LocalState.CANCELLED;
        return state.compareAndSet(LocalState.QUEUED, next);
    }

    public boolean markFinishedOnce() {
        while (true) {
            LocalState cur = state.get();
            if (cur == LocalState.QUEUED || cur == LocalState.FINISHED) {
                return false;
            }
            if (state.compareAndSet(cur, LocalState.FINISHED)) {
                return billingFinalized.compareAndSet(false, true);
            }
        }
    }

    public boolean claimBillingOnce() {
        return billingFinalized.compareAndSet(false, true);
    }

    private final Object callbackLock = new Object();
    private boolean queueTimersCancelled = false;
    private boolean startUpstreamRequested = false;
    private boolean startUpstreamExecuted = false;
    private boolean queuedCancelRequested = false;
    private boolean queuedTimeoutRequested = false;

    public void setQueueHeartbeatFuture(ScheduledFuture<?> future) {
        boolean cancelNow;
        synchronized (callbackLock) {
            this.queueHeartbeatFuture = future;
            cancelNow = queueTimersCancelled || state.get() != LocalState.QUEUED;
        }
        if (cancelNow && future != null) {
            future.cancel(false);
        }
    }

    public void setQueueDeadlineFuture(ScheduledFuture<?> future) {
        boolean cancelNow;
        synchronized (callbackLock) {
            this.queueDeadlineFuture = future;
            cancelNow = queueTimersCancelled || state.get() != LocalState.QUEUED;
        }
        if (cancelNow && future != null) {
            future.cancel(false);
        }
    }

    public void cancelQueueTimers() {
        ScheduledFuture<?> hb;
        ScheduledFuture<?> dl;
        synchronized (callbackLock) {
            queueTimersCancelled = true;
            hb = this.queueHeartbeatFuture;
            dl = this.queueDeadlineFuture;
        }
        if (hb != null) {
            hb.cancel(false);
        }
        if (dl != null) {
            dl.cancel(false);
        }
    }

    public void setExecTimeoutFuture(ScheduledFuture<?> future) {
        this.execTimeoutFuture = future;
    }

    public void setHardCapFuture(ScheduledFuture<?> future) {
        this.hardCapFuture = future;
    }

    public void cancelExecTimers() {
        ScheduledFuture<?> ef = this.execTimeoutFuture;
        if (ef != null) {
            ef.cancel(false);
        }
        ScheduledFuture<?> hc = this.hardCapFuture;
        if (hc != null) {
            hc.cancel(false);
        }
    }

    public void setUpstreamStreamFuture(CompletableFuture<HttpResponse<Void>> future) {
        this.upstreamStreamFuture = future;
    }

    public void setUpstreamUnaryFuture(CompletableFuture<HttpResponse<String>> future) {
        this.upstreamUnaryFuture = future;
    }

    public void cancelUpstreamFutures() {
        CompletableFuture<HttpResponse<Void>> sf = this.upstreamStreamFuture;
        if (sf != null) {
            sf.cancel(true);
        }
        CompletableFuture<HttpResponse<String>> uf = this.upstreamUnaryFuture;
        if (uf != null) {
            uf.cancel(true);
        }
    }

    public void setStartUpstreamCallback(Runnable callback) {
        Runnable runNow = null;
        synchronized (callbackLock) {
            this.startUpstreamCallback = callback;
            if (startUpstreamRequested && !startUpstreamExecuted && callback != null) {
                startUpstreamExecuted = true;
                runNow = callback;
            }
        }
        if (runNow != null) {
            runNow.run();
        }
    }

    public void startUpstreamAsync() {
        Runnable runNow = null;
        synchronized (callbackLock) {
            startUpstreamRequested = true;
            if (!startUpstreamExecuted && startUpstreamCallback != null) {
                startUpstreamExecuted = true;
                runNow = startUpstreamCallback;
            }
        }
        if (runNow != null) {
            runNow.run();
        }
    }

    public void setQueueTerminationCallbacks(Runnable cancelQueuedCallback, Runnable timeoutQueuedCallback) {
        Runnable runNow = null;
        synchronized (callbackLock) {
            this.cancelQueuedCallback = cancelQueuedCallback;
            this.timeoutQueuedCallback = timeoutQueuedCallback;
            if (queuedTimeoutRequested && timeoutQueuedCallback != null) {
                queuedTimeoutRequested = false;
                runNow = timeoutQueuedCallback;
            } else if (queuedCancelRequested && cancelQueuedCallback != null) {
                queuedCancelRequested = false;
                runNow = cancelQueuedCallback;
            }
        }
        if (runNow != null) {
            runNow.run();
        }
    }

    public void triggerQueuedCancel() {
        Runnable runNow = null;
        synchronized (callbackLock) {
            if (cancelQueuedCallback != null) {
                runNow = cancelQueuedCallback;
            } else {
                queuedCancelRequested = true;
            }
        }
        if (runNow != null) {
            runNow.run();
        }
    }

    public void triggerQueuedTimeout() {
        Runnable runNow = null;
        synchronized (callbackLock) {
            if (timeoutQueuedCallback != null) {
                runNow = timeoutQueuedCallback;
            } else {
                queuedTimeoutRequested = true;
            }
        }
        if (runNow != null) {
            runNow.run();
        }
    }

    public void setShutdownAbortCallback(java.util.function.Consumer<Boolean> callback) {
        this.shutdownAbortCallback = callback;
    }

    public void triggerShutdownAbort(boolean forceStop) {
        java.util.function.Consumer<Boolean> cb = this.shutdownAbortCallback;
        if (cb != null) {
            cb.accept(forceStop);
        }
    }
}
