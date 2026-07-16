package com.tradepulse.matching;

import com.tradepulse.common.Metrics;
import com.tradepulse.model.Order;
import com.tradepulse.model.Side;
import com.tradepulse.model.Trade;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.Deque;
import java.util.List;
import java.util.TreeMap;

/**
 * Price-time-priority order book for ONE symbol.
 *
 * CONCEPTS: THREAD CONFINEMENT - the most underrated concurrency strategy.
 * This class uses plain TreeMap/ArrayDeque and has ZERO synchronization,
 * yet the system is fully thread-safe, because MatchingEngine guarantees that
 * all access to a given book happens on exactly one thread (its shard).
 * This is precisely how real exchanges (LMAX, NSE, NASDAQ) achieve both
 * correctness and single-digit-microsecond latency: no locks on the hot path.
 */
public final class OrderBook {

    private final String symbol;
    // Bids: highest price first. Asks: lowest price first. FIFO inside a level (time priority).
    private final TreeMap<BigDecimal, Deque<Order>> bids = new TreeMap<>(Comparator.reverseOrder());
    private final TreeMap<BigDecimal, Deque<Order>> asks = new TreeMap<>();

    public OrderBook(String symbol) {
        this.symbol = symbol;
    }

    /** Match incoming order against the opposite side; rest the remainder. */
    public List<Trade> submit(Order incoming) {
        List<Trade> fills = new ArrayList<>();
        TreeMap<BigDecimal, Deque<Order>> opposite = incoming.side() == Side.BUY ? asks : bids;
        Order remaining = incoming;

        while (remaining.quantity() > 0 && !opposite.isEmpty()) {
            var bestLevel = opposite.firstEntry();
            boolean crosses = incoming.side() == Side.BUY
                    ? incoming.price().compareTo(bestLevel.getKey()) >= 0
                    : incoming.price().compareTo(bestLevel.getKey()) <= 0;
            if (!crosses) break;

            Deque<Order> queue = bestLevel.getValue();
            Order resting = queue.peekFirst();
            long qty = Math.min(remaining.quantity(), resting.quantity());

            fills.add(new Trade(
                    Metrics.INSTANCE.nextTradeId(), symbol,
                    incoming.side() == Side.BUY ? incoming.accountId() : resting.accountId(),
                    incoming.side() == Side.BUY ? resting.accountId() : incoming.accountId(),
                    bestLevel.getKey(), qty, Instant.now()));

            remaining = remaining.withQuantity(remaining.quantity() - qty);
            if (resting.quantity() == qty) {
                queue.pollFirst();
                if (queue.isEmpty()) opposite.pollFirstEntry();
            } else {
                queue.pollFirst();
                queue.addFirst(resting.withQuantity(resting.quantity() - qty));
            }
        }

        if (remaining.quantity() > 0) {
            var book = remaining.side() == Side.BUY ? bids : asks;
            book.computeIfAbsent(remaining.price(), p -> new ArrayDeque<>()).addLast(remaining);
        }
        return fills;
    }

    public int depth() {
        return bids.values().stream().mapToInt(Deque::size).sum()
             + asks.values().stream().mapToInt(Deque::size).sum();
    }
}
