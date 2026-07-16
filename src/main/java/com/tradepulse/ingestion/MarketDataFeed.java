package com.tradepulse.ingestion;

import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.model.MarketTick;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;

/**
 * Simulates an exchange market-data feed: N producer threads publish ticks into
 * a bounded buffer; M consumer threads drain it and fan out to listeners.
 * This is the canonical PRODUCER-CONSUMER pattern that decouples ingest rate
 * from processing rate.
 *
 * CONCEPTS:
 *  - Raw Thread + Runnable lifecycle (start/interrupt/join) - deliberately used
 *    here instead of a pool so the project shows both styles.
 *  - Cooperative cancellation: AtomicBoolean flag + interrupt. Interruption is
 *    a REQUEST; blocking calls throw InterruptedException, non-blocking code
 *    must check the flag. Never Thread.stop().
 *  - Restoring interrupt status (Thread.currentThread().interrupt()) when
 *    swallowing InterruptedException - so callers up-stack still see it.
 *  - ThreadLocalRandom: java.util.Random is a single contended CAS point when
 *    shared; ThreadLocalRandom gives each thread its own generator.
 *  - CopyOnWriteArrayList for the listener registry: reads (every tick) vastly
 *    outnumber writes (subscribe once at startup), the exact COW sweet spot.
 *  - ConcurrentHashMap for last-price cache.
 */
public final class MarketDataFeed {

    private static final List<String> SYMBOLS = List.of("AAPL", "INFY", "TCS", "RELIANCE", "HDFC");

    private final BoundedTickBuffer buffer = new BoundedTickBuffer(1_024);
    private final CopyOnWriteArrayList<Consumer<MarketTick>> listeners = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, BigDecimal> lastPrice = new ConcurrentHashMap<>();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final List<Thread> threads = new java.util.ArrayList<>();
    private final NamedThreadFactory producerFactory = new NamedThreadFactory("md-producer", false);
    private final NamedThreadFactory consumerFactory = new NamedThreadFactory("md-consumer", false);

    public void subscribe(Consumer<MarketTick> listener) {
        listeners.add(listener);
    }

    public BigDecimal lastPriceOf(String symbol) {
        return lastPrice.getOrDefault(symbol, BigDecimal.valueOf(100));
    }

    public void start(int producers, int consumers) {
        if (!running.compareAndSet(false, true)) return;   // idempotent start via CAS

        SYMBOLS.forEach(s -> lastPrice.put(s, BigDecimal.valueOf(100 + ThreadLocalRandom.current().nextInt(400))));

        for (int i = 0; i < producers; i++) {
            Thread t = producerFactory.newThread(this::produceLoop);
            threads.add(t);
            t.start();
        }
        for (int i = 0; i < consumers; i++) {
            Thread t = consumerFactory.newThread(this::consumeLoop);
            threads.add(t);
            t.start();
        }
    }

    private void produceLoop() {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {
                String symbol = SYMBOLS.get(rnd.nextInt(SYMBOLS.size()));
                BigDecimal drift = BigDecimal.valueOf(rnd.nextDouble(-0.5, 0.5));
                BigDecimal price = lastPrice.compute(symbol,
                        (s, p) -> p.add(drift).max(BigDecimal.ONE).setScale(2, RoundingMode.HALF_UP));
                buffer.put(new MarketTick(symbol, price, System.currentTimeMillis()));  // blocks when full
                Metrics.INSTANCE.increment("ticks.produced");
                TimeUnit.MICROSECONDS.sleep(rnd.nextInt(200, 800));
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();   // restore the flag, then exit cleanly
        }
    }

    private void consumeLoop() {
        try {
            while (running.get() && !Thread.currentThread().isInterrupted()) {
                MarketTick tick = buffer.poll(200, TimeUnit.MILLISECONDS);
                if (tick == null) continue;       // timeout: loop back and re-check flags
                Metrics.INSTANCE.increment("ticks.consumed");
                for (Consumer<MarketTick> l : listeners) {   // COW iteration: snapshot, never CME
                    l.accept(tick);
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }

    /** Two-phase stop: flip the flag, interrupt blocked threads, then join with timeout. */
    public void stop() throws InterruptedException {
        running.set(false);
        threads.forEach(Thread::interrupt);
        for (Thread t : threads) {
            t.join(2_000);                        // never join() unbounded in production
        }
    }

    public int backlog() { return buffer.size(); }
}
