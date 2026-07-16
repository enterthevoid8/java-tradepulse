package com.tradepulse.matching;

import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.model.Order;
import com.tradepulse.model.Trade;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/**
 * Sharded matching engine: symbols are hashed onto N single-threaded executors.
 * Every order for "AAPL" always lands on the same thread, so its OrderBook is
 * thread-confined and needs no locks - while different symbols still match in
 * parallel across shards.
 *
 * CONCEPTS:
 *  - Sharding / partitioned single-writer architecture (Kafka partitions,
 *    LMAX Disruptor, actor mailboxes are all this same idea).
 *  - newSingleThreadExecutor as a serialization point (an actor mailbox).
 *  - CompletableFuture as the async reply channel from the shard thread.
 *  - ConcurrentHashMap.computeIfAbsent for lazy per-symbol book creation
 *    (safe: only ever called from that symbol's own shard thread anyway).
 */
public final class MatchingEngine implements AutoCloseable {

    private final ExecutorService[] shards;
    private final ConcurrentHashMap<String, OrderBook> books = new ConcurrentHashMap<>();
    private final Consumer<Trade> tradePublisher;

    public MatchingEngine(int shardCount, Consumer<Trade> tradePublisher) {
        this.tradePublisher = tradePublisher;
        this.shards = new ExecutorService[shardCount];
        NamedThreadFactory factory = new NamedThreadFactory("match-shard", false);
        for (int i = 0; i < shardCount; i++) {
            shards[i] = Executors.newSingleThreadExecutor(factory);
        }
    }

    /** Deterministic symbol -> shard routing. */
    private ExecutorService shardFor(String symbol) {
        return shards[Math.floorMod(symbol.hashCode(), shards.length)];
    }

    public CompletableFuture<List<Trade>> submit(Order order) {
        return CompletableFuture.supplyAsync(() -> {
            OrderBook book = books.computeIfAbsent(order.symbol(), OrderBook::new);
            List<Trade> fills = book.submit(order);            // lock-free: thread-confined
            Metrics.INSTANCE.increment("orders.matched");
            Metrics.INSTANCE.add("trades.executed", fills.size());
            fills.forEach(tradePublisher);
            return fills;
        }, shardFor(order.symbol()));
    }

    public int totalRestingOrders() {
        return books.values().stream().mapToInt(OrderBook::depth).sum();
    }

    @Override
    public void close() {
        for (ExecutorService shard : shards) {
            com.tradepulse.common.Pools.shutdownGracefully(shard, "match-shard");
        }
    }
}
