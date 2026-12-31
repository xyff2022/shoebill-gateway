package com.shoebill.gateway.proxy;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import com.shoebill.ratelimiter.LeaseHandle;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.springframework.web.context.request.async.DeferredResult;

/**
 * Regression tests for PendingRequest callback rendezvous and late-registered queue timer cancellation
 * when /internal/ratelimiter/grant or timeout/cancel arrives before ENQUEUED callback registration.
 */
class PendingRequestCallbackRendezvousTest {

    private static PendingRequest newQueuedRequest() {
        long now = System.currentTimeMillis();
        LeaseHandle lease = new LeaseHandle("req-race-1", 1L, 1L, 1L, 100L, 10_000L);
        return new PendingRequest(
                "req-race-1",
                false,
                now,
                now + 60_000L,
                lease,
                "q_1_1_1",
                null,
                new DeferredResult<>(60_000L)
        );
    }

    @Test
    void startUpstreamRequestedBeforeCallbackRegistrationRunsExactlyOnceOnRegister() {
        PendingRequest pr = newQueuedRequest();
        AtomicInteger runs = new AtomicInteger(0);

        assertThat(pr.tryTransitionToRunning()).isTrue();
        pr.startUpstreamAsync();
        assertThat(runs.get()).isEqualTo(0);

        pr.setStartUpstreamCallback(runs::incrementAndGet);
        assertThat(runs.get()).isEqualTo(1);

        // Duplicate grant callbacks must not launch upstream twice
        pr.startUpstreamAsync();
        assertThat(runs.get()).isEqualTo(1);
    }

    @Test
    void queuedTimeoutOrCancelRequestedBeforeRegistrationRunsOnRegister() {
        PendingRequest prTimeout = newQueuedRequest();
        AtomicInteger timeoutRuns = new AtomicInteger(0);
        AtomicInteger cancelRuns = new AtomicInteger(0);

        prTimeout.triggerQueuedTimeout();
        prTimeout.setQueueTerminationCallbacks(cancelRuns::incrementAndGet, timeoutRuns::incrementAndGet);
        assertThat(timeoutRuns.get()).isEqualTo(1);
        assertThat(cancelRuns.get()).isEqualTo(0);

        PendingRequest prCancel = newQueuedRequest();
        AtomicInteger cancelOnlyRuns = new AtomicInteger(0);
        prCancel.triggerQueuedCancel();
        prCancel.setQueueTerminationCallbacks(cancelOnlyRuns::incrementAndGet, () -> {});
        assertThat(cancelOnlyRuns.get()).isEqualTo(1);
    }

    @Test
    void lateRegisteredQueueTimersAreImmediatelyCancelledAfterCancelQueueTimersOrRunning() {
        PendingRequest pr = newQueuedRequest();
        pr.cancelQueueTimers();

        ScheduledFuture<?> lateHeartbeat = mock(ScheduledFuture.class);
        ScheduledFuture<?> lateDeadline = mock(ScheduledFuture.class);
        pr.setQueueHeartbeatFuture(lateHeartbeat);
        pr.setQueueDeadlineFuture(lateDeadline);

        verify(lateHeartbeat).cancel(false);
        verify(lateDeadline).cancel(false);
    }
}
