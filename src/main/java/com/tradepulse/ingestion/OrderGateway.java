package com.tradepulse.ingestion;

import com.tradepulse.common.CorrelationId;
import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.matching.MatchingEngine;
import com.tradepulse.model.Order;
import com.tradepulse.risk.RiskEngine;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * The front door: client orders land in a BOUNDED BlockingQueue; a small team
 * of dispatcher threads pulls them through risk and into the matching engine.
 *
 * CONCEPTS:
 *  - ArrayBlockingQueue: bounded, array-backed, single-lock. The bound IS the
 *    design: when clients out-pace the system, offer(timeout) fails fast and
 *    we reject at the edge instead of dying deep inside with an OOM.
 *    (LinkedBlockingQueue = two locks, higher throughput, optionally unbounded;
 *    SynchronousQueue = zero capacity, direct handoff - used by cachedThreadPool.)
 *  - POISON PILL shutdown: one sentinel per consumer unblocks take() cleanly,
 *    guaranteeing already-accepted orders are fully drained before exit.
 *  - Async pipeline chaining: risk (CompletableFuture) -> matching (sharded
 *    executor) -> downstream, with the correlation id carried across each hop.
 */
public final class OrderGateway implements AutoCloseable {

    private static final Order POISON = Order.of("poison", "-", "-",
            com.tradepulse.model.Side.BUY, java.math.BigDecimal.ONE, 0);

    private final BlockingQueue<Order> inbound = new ArrayBlockingQueue<>(2_048);
    private final List<Thread> dispatchers = new ArrayList<>();
    private final RiskEngine riskEngine;
    private final MatchingEngine matchingEngine;
    private final int dispatcherCount;

    public OrderGateway(RiskEngine riskEngine, MatchingEngine matchingEngine, int dispatcherCount) {
        this.riskEngine = riskEngine;
        this.matchingEngine = matchingEngine;
        this.dispatcherCount = dispatcherCount;
    }

    public void start() {
        NamedThreadFactory factory = new NamedThreadFactory("gateway", false);
        for (int i = 0; i < dispatcherCount; i++) {
            Thread t = factory.newThread(this::dispatchLoop);
            dispatchers.add(t);
            t.start();
        }
    }

    /** Called by client threads. Bounded, timed offer = backpressure at the edge. */
    public boolean submit(Order order) {
        try {
            boolean accepted = inbound.offer(order, 50, TimeUnit.MILLISECONDS);
            Metrics.INSTANCE.increment(accepted ? "gateway.accepted" : "gateway.rejected");
            return accepted;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void dispatchLoop() {
        try {
            while (true) {
                Order order = inbound.take();              // blocks; woken by pill on shutdown
                if (order == POISON) break;

                CorrelationId.set(order.correlationId());
                try {
                    riskEngine.evaluate(order).thenAccept(decision -> {
                        if (decision.approved()) {
                            matchingEngine.submit(decision.order());
                        } else {
                            Metrics.INSTANCE.increment("orders.blocked_by_risk");
                        }
                    });
                } finally {
                    CorrelationId.clear();                 // pooled thread hygiene
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Drain-then-stop: pills are queued AFTER real orders, so nothing accepted is lost. */
    @Override
    public void close() {
        try {
            for (int i = 0; i < dispatcherCount; i++) {
                inbound.put(POISON);
            }
            for (Thread t : dispatchers) {
                t.join(3_000);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public int backlog() { return inbound.size(); }
}
