package com.tradepulse.notification;

import com.tradepulse.common.Metrics;
import com.tradepulse.model.Trade;

import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Fan-out of trade confirmations to email/SMS/push - thousands of concurrent,
 * slow, I/O-bound calls. This is EXACTLY the workload virtual threads
 * (Project Loom, standard since Java 21) were built for.
 *
 * CONCEPTS:
 *  - Executors.newVirtualThreadPerTaskExecutor(): one cheap virtual thread per
 *    notification. Blocking a virtual thread parks it and frees its carrier -
 *    so 10,000 concurrent "sleeping" sends cost almost nothing. With platform
 *    threads this would need a huge pool or async spaghetti.
 *  - When NOT to use them: CPU-bound work gains nothing (still limited by
 *    cores), and synchronized blocks that guard long/blocking operations can
 *    PIN a virtual thread to its carrier - prefer ReentrantLock in code that
 *    virtual threads execute (which the rest of this project already does).
 *  - Structured lifecycle: the executor is closed on shutdown, which waits for
 *    submitted tasks - virtual threads are cheap, but leaks are still leaks.
 */
public final class NotificationService implements AutoCloseable {

    private final ExecutorService virtualExecutor = Executors.newVirtualThreadPerTaskExecutor();

    public void notifyParties(Trade trade) {
        // Three sends per trade, each on its own virtual thread.
        virtualExecutor.execute(() -> send("email", trade.buyAccount(), trade));
        virtualExecutor.execute(() -> send("email", trade.sellAccount(), trade));
        virtualExecutor.execute(() -> send("push",  trade.buyAccount(),  trade));
    }

    private void send(String channel, String account, Trade trade) {
        try {
            // Simulated slow gateway: blocking here is FINE - it parks the
            // virtual thread, the carrier thread moves on to other work.
            TimeUnit.MILLISECONDS.sleep(ThreadLocalRandom.current().nextLong(20, 120));
            Metrics.INSTANCE.increment("notifications.sent." + channel);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    @Override
    public void close() {
        virtualExecutor.close();   // ExecutorService is AutoCloseable since 19: shutdown + await
    }
}
