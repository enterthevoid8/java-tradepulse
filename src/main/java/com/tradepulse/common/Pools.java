package com.tradepulse.common;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;

/**
 * The canonical two-phase ExecutorService shutdown (straight from the
 * ExecutorService javadoc) that every production service needs.
 */
public final class Pools {

    private Pools() {}

    public static void shutdownGracefully(ExecutorService pool, String name) {
        pool.shutdown();                        // phase 1: stop intake, finish queued work
        try {
            if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                pool.shutdownNow();             // phase 2: interrupt stragglers
                if (!pool.awaitTermination(5, TimeUnit.SECONDS)) {
                    System.err.println(name + " did not terminate");
                }
            }
        } catch (InterruptedException e) {
            pool.shutdownNow();
            Thread.currentThread().interrupt(); // preserve interrupt status
        }
    }
}
