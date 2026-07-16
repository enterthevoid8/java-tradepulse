package com.tradepulse.model;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CONCEPTS: immutability as a concurrency strategy. A record with final,
 * immutable fields is safely publishable to any thread with no synchronization:
 * there is simply no mutable state to race on. This is the single cheapest
 * thread-safety technique and should always be the first tool you reach for.
 */
public record Order(
        long id,
        String correlationId,
        String accountId,
        String symbol,
        Side side,
        BigDecimal price,
        long quantity,
        Instant createdAt) {

    private static final AtomicLong SEQ = new AtomicLong();

    public static Order of(String correlationId, String accountId, String symbol,
                           Side side, BigDecimal price, long quantity) {
        return new Order(SEQ.incrementAndGet(), correlationId, accountId, symbol,
                side, price, quantity, Instant.now());
    }

    public Order withQuantity(long remaining) {
        return new Order(id, correlationId, accountId, symbol, side, price, remaining, createdAt);
    }
}
