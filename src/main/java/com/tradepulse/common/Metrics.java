package com.tradepulse.common;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;

/**
 * Hot-path counters shared by dozens of threads.
 *
 * CONCEPTS:
 *  - LongAdder vs AtomicLong: AtomicLong CAS-loops on ONE memory cell, so under
 *    heavy write contention threads spin retrying. LongAdder stripes the value
 *    across cells (one per contending thread group) and sums on read. Rule of
 *    thumb: write-heavy metrics -> LongAdder; read-heavy or compareAndSet
 *    semantics -> AtomicLong.
 *  - ConcurrentHashMap.computeIfAbsent for atomic get-or-create.
 *  - volatile for a single-writer / many-reader gauge (visibility, not atomicity).
 */
public final class Metrics {

    public static final Metrics INSTANCE = new Metrics();

    private final ConcurrentHashMap<String, LongAdder> counters = new ConcurrentHashMap<>();
    private final AtomicLong lastTradeId = new AtomicLong();     // needs get-and-increment semantics
    private volatile long lastHeartbeatEpochMs = 0;              // single writer, many readers

    private Metrics() {}

    public void increment(String name)            { counter(name).increment(); }
    public void add(String name, long delta)      { counter(name).add(delta); }
    public long value(String name)                { return counter(name).sum(); }
    public long nextTradeId()                     { return lastTradeId.incrementAndGet(); }

    public void heartbeat()                       { lastHeartbeatEpochMs = System.currentTimeMillis(); }
    public long lastHeartbeat()                   { return lastHeartbeatEpochMs; }

    private LongAdder counter(String name) {
        // Atomic "get or create" - the mapping function runs at most once per key.
        return counters.computeIfAbsent(name, k -> new LongAdder());
    }

    public Map<String, Long> snapshot() {
        // Weakly consistent iteration: safe while writers keep writing.
        return counters.entrySet().stream()
                .collect(java.util.stream.Collectors.toMap(Map.Entry::getKey, e -> e.getValue().sum()));
    }
}
