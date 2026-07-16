package com.tradepulse.settlement;

import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.model.Trade;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.BrokenBarrierException;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * End-of-window settlement: trades accumulate all day; every N seconds a batch
 * is cut and settled by a fixed team of workers that must move through phases
 * IN LOCKSTEP (validate all -> net all -> post all), because netting cannot
 * start until every worker finished validating its slice.
 *
 * CONCEPTS:
 *  - ScheduledExecutorService: scheduleWithFixedDelay (not fixedRate) so a slow
 *    batch never causes overlapping runs - the classic cron-in-JVM choice.
 *  - ConcurrentLinkedQueue as a lock-free (CAS-based, Michael-Scott) unbounded
 *    intake for trade events - producers never block.
 *  - CyclicBarrier synchronizing worker phases, with a BARRIER ACTION that runs
 *    exactly once per phase crossing to aggregate results. "Cyclic" because we
 *    reuse it for both phase boundaries.
 */
public final class SettlementService implements AutoCloseable {

    private static final int WORKERS = 4;

    private final ConcurrentLinkedQueue<Trade> pending = new ConcurrentLinkedQueue<>();
    private final ScheduledExecutorService scheduler =
            Executors.newSingleThreadScheduledExecutor(new NamedThreadFactory("settle-cron", false));
    private final ExecutorService workers =
            Executors.newFixedThreadPool(WORKERS, new NamedThreadFactory("settle-worker", false));

    public void enqueue(Trade trade) {
        pending.offer(trade);          // lock-free, never blocks the matching shard
    }

    public void start(long intervalSeconds) {
        scheduler.scheduleWithFixedDelay(this::settleBatch, intervalSeconds, intervalSeconds, TimeUnit.SECONDS);
    }

    private void settleBatch() {
        // Drain a consistent batch snapshot.
        List<Trade> batch = new ArrayList<>();
        Trade t;
        while ((t = pending.poll()) != null) batch.add(t);
        if (batch.isEmpty()) return;

        // Partition batch across workers.
        List<List<Trade>> slices = new ArrayList<>();
        for (int i = 0; i < WORKERS; i++) slices.add(new ArrayList<>());
        for (int i = 0; i < batch.size(); i++) slices.get(i % WORKERS).add(batch.get(i));

        CyclicBarrier barrier = new CyclicBarrier(WORKERS,
                () -> Metrics.INSTANCE.increment("settlement.phase_completed"));  // barrier action

        for (List<Trade> slice : slices) {
            workers.execute(() -> {
                try {
                    validate(slice);
                    barrier.await();               // phase 1 -> 2: wait for ALL validators
                    net(slice);
                    barrier.await();               // phase 2 -> 3 (barrier auto-resets: cyclic)
                    post(slice);
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } catch (BrokenBarrierException e) {
                    // A peer failed or was interrupted - abort this batch consistently.
                    Metrics.INSTANCE.increment("settlement.broken_barrier");
                }
            });
        }
        Metrics.INSTANCE.add("settlement.trades_settled", batch.size());
    }

    private void validate(List<Trade> slice) { busyWork(slice.size()); }
    private void net(List<Trade> slice)      { busyWork(slice.size()); }
    private void post(List<Trade> slice)     { busyWork(slice.size()); }

    private void busyWork(int units) {
        try {
            TimeUnit.MILLISECONDS.sleep(Math.min(20, units / 10 + 1));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    public int backlog() { return pending.size(); }

    @Override
    public void close() {
        com.tradepulse.common.Pools.shutdownGracefully(scheduler, "settle-cron");
        com.tradepulse.common.Pools.shutdownGracefully(workers, "settle-workers");
    }
}
