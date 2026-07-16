package com.tradepulse.risk;

import com.tradepulse.common.NamedThreadFactory;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;

/**
 * Token-bucket rate limiter guarding a downstream dependency (e.g. the risk
 * vendor API allows 500 req/s - exceed it and you get banned).
 *
 * CONCEPTS:
 *  - Semaphore as a permit pool: tryAcquire() is the non-blocking "shed load"
 *    variant; acquire() would create an unbounded queue of blocked threads,
 *    which is how outages cascade.
 *  - ScheduledExecutorService refilling permits at a fixed rate.
 *  - Daemon scheduler thread so it never blocks JVM exit.
 */
public final class RateLimiter implements AutoCloseable {

    private final Semaphore permits;
    private final int maxPermits;
    private final ScheduledExecutorService refiller =
            Executors.newSingleThreadScheduledExecutor(new NamedThreadFactory("rate-refill", true));

    public RateLimiter(int permitsPerSecond) {
        this.maxPermits = permitsPerSecond;
        this.permits = new Semaphore(permitsPerSecond);
        // Refill in 10 slices per second for smoother pacing than one big refill.
        int slice = Math.max(1, permitsPerSecond / 10);
        refiller.scheduleAtFixedRate(() -> {
            int deficit = maxPermits - permits.availablePermits();
            if (deficit > 0) permits.release(Math.min(slice, deficit));
        }, 100, 100, TimeUnit.MILLISECONDS);
    }

    /** Non-blocking: caller decides what rejection means (fail fast, queue, retry). */
    public boolean tryAcquire() {
        return permits.tryAcquire();
    }

    /** Bounded blocking acquire - the middle ground. */
    public boolean tryAcquire(long timeout, TimeUnit unit) throws InterruptedException {
        return permits.tryAcquire(timeout, unit);
    }

    @Override
    public void close() {
        refiller.shutdownNow();
    }
}
