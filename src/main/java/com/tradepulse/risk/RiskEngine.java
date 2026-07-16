package com.tradepulse.risk;

import com.tradepulse.common.CorrelationId;
import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.model.Order;

import java.math.BigDecimal;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Pre-trade risk: every order must pass THREE independent checks (fraud score,
 * exposure limit, compliance/sanctions) before it may reach the matching engine.
 * The checks are independent I/O-ish calls, so we run them IN PARALLEL and only
 * pay for the slowest one instead of the sum.
 *
 * CONCEPTS:
 *  - Hand-configured ThreadPoolExecutor: core/max sizing, BOUNDED queue,
 *    keep-alive, CallerRunsPolicy as natural backpressure (when the pool is
 *    saturated the submitting thread does the work itself, which slows the
 *    producer down - a self-regulating system).
 *  - CompletableFuture composition: supplyAsync on an explicit executor
 *    (NEVER the shared commonPool for I/O in production), thenCombine to merge
 *    results, allOf-style joining, orTimeout for a hard SLA, and
 *    exceptionally for fallbacks.
 */
public final class RiskEngine implements AutoCloseable {

    public record RiskDecision(Order order, boolean approved, String reason) {}

    private final ThreadPoolExecutor pool;
    private final RateLimiter vendorLimiter = new RateLimiter(2_000);

    public RiskEngine() {
        this.pool = new ThreadPoolExecutor(
                8,                              // core: sized for steady-state parallel checks
                16,                             // max: burst headroom
                30, TimeUnit.SECONDS,           // idle threads above core die after 30s
                new LinkedBlockingQueue<>(500), // BOUNDED. Unbounded queues hide overload until OOM.
                new NamedThreadFactory("risk", false),
                new ThreadPoolExecutor.CallerRunsPolicy());
    }

    public CompletableFuture<RiskDecision> evaluate(Order order) {
        String cid = order.correlationId();

        CompletableFuture<Boolean> fraud = CompletableFuture.supplyAsync(
                withCid(cid, () -> fraudCheck(order)), pool);

        CompletableFuture<Boolean> exposure = CompletableFuture.supplyAsync(
                withCid(cid, () -> exposureCheck(order)), pool);

        CompletableFuture<Boolean> compliance = CompletableFuture.supplyAsync(
                withCid(cid, () -> complianceCheck(order)), pool);

        return fraud
                .thenCombine(exposure, (f, e) -> f && e)
                .thenCombine(compliance, (fe, c) -> fe && c)
                .orTimeout(500, TimeUnit.MILLISECONDS)          // hard SLA on the whole fan-out
                .thenApply(ok -> {
                    Metrics.INSTANCE.increment(ok ? "risk.approved" : "risk.rejected");
                    return new RiskDecision(order, ok, ok ? "OK" : "limit-breach");
                })
                .exceptionally(ex -> {                          // fallback: fail CLOSED for money
                    Metrics.INSTANCE.increment("risk.errors");
                    String reason = ex.getCause() instanceof TimeoutException ? "sla-timeout" : "error";
                    return new RiskDecision(order, false, reason);
                });
    }

    /** Propagate the ThreadLocal correlation id across the async boundary. */
    private <T> java.util.function.Supplier<T> withCid(String cid, java.util.function.Supplier<T> s) {
        return () -> {
            CorrelationId.set(cid);
            try {
                return s.get();
            } finally {
                CorrelationId.clear();
            }
        };
    }

    private boolean fraudCheck(Order order) {
        simulateLatency(2, 8);
        return ThreadLocalRandom.current().nextInt(100) > 1;    // 1% flagged
    }

    private boolean exposureCheck(Order order) {
        simulateLatency(1, 5);
        return order.price().multiply(BigDecimal.valueOf(order.quantity()))
                .compareTo(BigDecimal.valueOf(10_000_000)) < 0;
    }

    private boolean complianceCheck(Order order) {
        if (!vendorLimiter.tryAcquire()) {                      // shed load instead of queueing
            Metrics.INSTANCE.increment("risk.rate_limited");
            return true;                                        // degraded mode: soft-pass, log it
        }
        simulateLatency(2, 10);
        return true;
    }

    private void simulateLatency(int minMs, int maxMs) {
        try {
            TimeUnit.MILLISECONDS.sleep(ThreadLocalRandom.current().nextLong(minMs, maxMs));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        vendorLimiter.close();
        com.tradepulse.common.Pools.shutdownGracefully(pool, "risk-pool");
    }

}
