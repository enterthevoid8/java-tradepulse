package com.tradepulse.common;

import java.util.concurrent.ThreadFactory;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Production thread pools should NEVER use the default thread factory:
 * "pool-7-thread-3" in a thread dump tells you nothing at 3 AM during an incident.
 *
 * CONCEPTS: ThreadFactory, daemon threads, uncaught exception handlers,
 * AtomicInteger for lock-free sequence generation.
 */
public final class NamedThreadFactory implements ThreadFactory {

    private final String prefix;
    private final boolean daemon;
    private final AtomicInteger sequence = new AtomicInteger(1);

    public NamedThreadFactory(String prefix, boolean daemon) {
        this.prefix = prefix;
        this.daemon = daemon;
    }

    @Override
    public Thread newThread(Runnable task) {
        Thread t = new Thread(task, prefix + "-" + sequence.getAndIncrement());
        t.setDaemon(daemon);
        // Without this, an uncaught exception in a raw Thread (not a pool task)
        // silently kills the thread. Always log it.
        t.setUncaughtExceptionHandler((thread, ex) ->
                System.err.printf("[FATAL] Uncaught exception in %s: %s%n", thread.getName(), ex));
        return t;
    }
}
