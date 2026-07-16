package com.tradepulse.analytics;

import com.tradepulse.model.Trade;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ForkJoinPool;
import java.util.stream.Collectors;

/**
 * CONCEPTS:
 *  - A DEDICATED ForkJoinPool. Parallel streams and CompletableFuture default
 *    to ForkJoinPool.commonPool(); if any library blocks or floods it, every
 *    other user of the common pool in the JVM stalls. Isolating analytics into
 *    its own pool is standard production hygiene.
 *  - Parallel streams for embarrassingly parallel aggregation, executed inside
 *    our pool via the submit-a-task trick.
 *  - Synchronized collection view (history) vs concurrent collections:
 *    we copy under lock for a consistent snapshot, then compute lock-free.
 */
public final class AnalyticsService implements AutoCloseable {

    private final ForkJoinPool pool = new ForkJoinPool(
            Math.max(2, Runtime.getRuntime().availableProcessors() - 1));
    private final List<Trade> history = java.util.Collections.synchronizedList(new java.util.ArrayList<>());
    private final ConcurrentHashMap<String, BigDecimal> vwapCache = new ConcurrentHashMap<>();

    public void record(Trade trade) {
        history.add(trade);
    }

    public BigDecimal vwapOf(String symbol) {
        List<Trade> snapshot = snapshotFor(symbol);
        if (snapshot.isEmpty()) return BigDecimal.ZERO;
        // Run the RecursiveTask in OUR pool, not the common pool.
        BigDecimal vwap = pool.invoke(new VwapCalculator(snapshot)).vwap();
        vwapCache.put(symbol, vwap);
        return vwap;
    }

    /** Per-symbol trade counts via parallel stream, confined to our pool. */
    public Map<String, Long> tradeCountBySymbol() {
        List<Trade> snapshot;
        synchronized (history) {                       // consistent copy of a synchronized list
            snapshot = List.copyOf(history);
        }
        try {
            return pool.submit(() ->
                    snapshot.parallelStream()
                            .collect(Collectors.groupingByConcurrent(Trade::symbol, Collectors.counting()))
            ).get();
        } catch (Exception e) {
            Thread.currentThread().interrupt();
            return Map.of();
        }
    }

    private List<Trade> snapshotFor(String symbol) {
        synchronized (history) {
            return history.stream().filter(t -> t.symbol().equals(symbol)).collect(Collectors.toList());
        }
    }

    public int tradesRecorded() {
        return history.size();
    }

    @Override
    public void close() {
        pool.shutdown();
    }
}
