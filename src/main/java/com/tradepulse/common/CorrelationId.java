package com.tradepulse.common;

import java.util.UUID;

/**
 * Correlation IDs let you trace one order's journey across a dozen threads in logs.
 *
 * CONCEPTS: ThreadLocal (per-thread state without synchronization),
 * mandatory cleanup to avoid leaks when threads are pooled and reused.
 */
public final class CorrelationId {

    // Each thread gets its own independent copy - zero contention, zero locking.
    private static final ThreadLocal<String> CURRENT = ThreadLocal.withInitial(() -> "unset");

    private CorrelationId() {}

    public static String generate() {
        return UUID.randomUUID().toString().substring(0, 8);
    }

    public static void set(String id)  { CURRENT.set(id); }
    public static String get()         { return CURRENT.get(); }

    /**
     * CRITICAL in pooled environments: pool threads are reused. If you don't remove
     * the value, the next task on this thread inherits a stale correlation id
     * (a classic production bug) and the ThreadLocal map can pin memory (leak).
     */
    public static void clear() { CURRENT.remove(); }

    /** Wraps a task so the correlation id survives the hop onto another thread. */
    public static Runnable wrap(String id, Runnable task) {
        return () -> {
            set(id);
            try {
                task.run();
            } finally {
                clear();
            }
        };
    }
}
