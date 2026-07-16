package com.tradepulse;

import com.tradepulse.analytics.AnalyticsService;
import com.tradepulse.common.CorrelationId;
import com.tradepulse.common.Metrics;
import com.tradepulse.common.NamedThreadFactory;
import com.tradepulse.ingestion.MarketDataFeed;
import com.tradepulse.ingestion.OrderGateway;
import com.tradepulse.lifecycle.ShutdownCoordinator;
import com.tradepulse.lifecycle.StartupCoordinator;
import com.tradepulse.matching.MatchingEngine;
import com.tradepulse.model.Order;
import com.tradepulse.model.Side;
import com.tradepulse.portfolio.Account;
import com.tradepulse.portfolio.PositionService;
import com.tradepulse.portfolio.TransferService;
import com.tradepulse.risk.RiskEngine;
import com.tradepulse.settlement.SettlementService;

import java.math.BigDecimal;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

/**
 * Wires the whole platform together and drives a realistic load simulation:
 *
 *   client threads (virtual) -> OrderGateway [ArrayBlockingQueue]
 *        -> RiskEngine [ThreadPoolExecutor + CompletableFuture fan-out + Semaphore]
 *        -> MatchingEngine [sharded single-thread executors, thread-confined books]
 *        -> Trade fan-out: PositionService [StampedLock]
 *                          SettlementService [ConcurrentLinkedQueue + CyclicBarrier]
 *                          AnalyticsService [ForkJoinPool + parallel streams]
 *                          NotificationService [virtual threads]
 *   MarketDataFeed [raw threads + hand-rolled Condition buffer] feeds prices.
 *   Startup gated by CountDownLatch; shutdown phased via Phaser.
 */
public final class TradePulseApplication {

    public static void main(String[] args) throws Exception {
        System.out.println("=== TradePulse: concurrent trading platform ===\n");

        // ---------- construct ----------
        StartupCoordinator startup = new StartupCoordinator(6);
        PositionService positions = new PositionService();
        SettlementService settlement = new SettlementService();
        AnalyticsService analytics = new AnalyticsService();
        var notifications = new com.tradepulse.notification.NotificationService();

        MatchingEngine matching = new MatchingEngine(4, trade -> {
            positions.apply(trade);
            settlement.enqueue(trade);
            analytics.record(trade);
            notifications.notifyParties(trade);
        });
        RiskEngine risk = new RiskEngine();
        OrderGateway gateway = new OrderGateway(risk, matching, 4);
        MarketDataFeed feed = new MarketDataFeed();

        // ---------- parallel startup, gated by CountDownLatch ----------
        var startupPool = Executors.newFixedThreadPool(6, new NamedThreadFactory("boot", false));
        startupPool.execute(() -> { feed.start(3, 2);      startup.serviceReady("market-data-feed"); });
        startupPool.execute(() -> { gateway.start();       startup.serviceReady("order-gateway"); });
        startupPool.execute(() -> { settlement.start(3);   startup.serviceReady("settlement"); });
        startupPool.execute(() ->   startup.serviceReady("risk-engine"));
        startupPool.execute(() ->   startup.serviceReady("matching-engine"));
        startupPool.execute(() ->   startup.serviceReady("analytics"));

        if (!startup.awaitAllReady(10, TimeUnit.SECONDS)) {
            throw new IllegalStateException("Platform failed to start within SLA");
        }
        startupPool.shutdown();
        System.out.println("\n[startup] all services ready - market OPEN\n");

        // ---------- phased shutdown wiring ----------
        ShutdownCoordinator shutdown = new ShutdownCoordinator();
        shutdown.register(phased("market-data-feed", p -> { if (p == 0) feed.stop(); }));
        shutdown.register(phased("order-gateway",    p -> { if (p == 0) gateway.close(); }));
        shutdown.register(phased("risk-engine",      p -> { if (p == 1) risk.close(); }));
        shutdown.register(phased("matching-engine",  p -> { if (p == 1) matching.close(); }));
        shutdown.register(phased("settlement",       p -> { if (p == 2) settlement.close(); }));
        shutdown.register(phased("post-trade",       p -> { if (p == 2) { analytics.close(); notifications.close(); } }));

        // ---------- load: virtual-thread client swarm ----------
        List<String> accounts = List.of("ACC-ALPHA", "ACC-BETA", "ACC-GAMMA", "ACC-DELTA", "ACC-OMEGA");
        List<String> symbols  = List.of("AAPL", "INFY", "TCS", "RELIANCE", "HDFC");

        int clientCount = 200, ordersPerClient = 25;
        try (var clients = Executors.newVirtualThreadPerTaskExecutor()) {
            CompletableFuture<?>[] sessions = new CompletableFuture<?>[clientCount];
            for (int c = 0; c < clientCount; c++) {
                sessions[c] = CompletableFuture.runAsync(() -> {
                    ThreadLocalRandom rnd = ThreadLocalRandom.current();
                    for (int i = 0; i < ordersPerClient; i++) {
                        String symbol = symbols.get(rnd.nextInt(symbols.size()));
                        BigDecimal ref = feed.lastPriceOf(symbol);
                        BigDecimal px = ref.add(BigDecimal.valueOf(rnd.nextDouble(-1.5, 1.5)))
                                .setScale(2, java.math.RoundingMode.HALF_UP).max(BigDecimal.ONE);
                        Order order = Order.of(CorrelationId.generate(),
                                accounts.get(rnd.nextInt(accounts.size())), symbol,
                                rnd.nextBoolean() ? Side.BUY : Side.SELL, px,
                                rnd.nextLong(1, 500));
                        gateway.submit(order);
                        try { TimeUnit.MILLISECONDS.sleep(rnd.nextLong(1, 15)); }
                        catch (InterruptedException e) { Thread.currentThread().interrupt(); return; }
                    }
                }, clients);
            }
            CompletableFuture.allOf(sessions).join();
        }
        System.out.println("[load] all client sessions complete\n");

        // ---------- concurrent treasury transfers: deadlock-free by construction ----------
        Account a = new Account("TREAS-A", BigDecimal.valueOf(1_000_000));
        Account b = new Account("TREAS-B", BigDecimal.valueOf(1_000_000));
        TransferService transfers = new TransferService();
        Thread t1 = new Thread(() -> {
            for (int i = 0; i < 5_000; i++) transfers.transferOrdered(a, b, BigDecimal.TEN);
        }, "treasury-1");
        Thread t2 = new Thread(() -> {
            for (int i = 0; i < 5_000; i++) transfers.transferOrdered(b, a, BigDecimal.TEN);
        }, "treasury-2");
        Thread t3 = new Thread(() -> {
            try {
                for (int i = 0; i < 2_000; i++) transfers.transferWithTryLock(a, b, BigDecimal.ONE, 100, TimeUnit.MILLISECONDS);
            } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }, "treasury-3");
        t1.start(); t2.start(); t3.start();
        t1.join(); t2.join(); t3.join();
        System.out.printf("[treasury] balances after 12,000 opposing transfers: A=%s B=%s (sum conserved: %s)%n%n",
                a.balance(), b.balance(), a.balance().add(b.balance()));

        // ---------- monitoring heartbeat ----------
        ScheduledExecutorService monitor = Executors.newSingleThreadScheduledExecutor(
                new NamedThreadFactory("monitor", true));
        monitor.scheduleAtFixedRate(Metrics.INSTANCE::heartbeat, 0, 1, TimeUnit.SECONDS);

        // Let matching, settlement and market data churn.
        System.out.println("[run] letting pipeline drain and settlement window fire...");
        TimeUnit.SECONDS.sleep(8);

        // ---------- analytics on live data ----------
        System.out.println("\n=== Analytics (ForkJoin + parallel streams) ===");
        for (String s : symbols) {
            System.out.printf("  %-9s VWAP=%-10s notional=%s%n",
                    s, analytics.vwapOf(s), positions.notionalTraded(s));
        }
        System.out.println("  Trade counts: " + new TreeMap<>(analytics.tradeCountBySymbol()));
        System.out.printf("  Position ACC-ALPHA/AAPL (StampedLock optimistic read): %d%n",
                positions.position("ACC-ALPHA", "AAPL"));

        // ---------- metrics ----------
        System.out.println("\n=== Metrics snapshot ===");
        Map<String, Long> snap = new TreeMap<>(Metrics.INSTANCE.snapshot());
        snap.forEach((k, v) -> System.out.printf("  %-30s %,d%n", k, v));
        System.out.printf("  %-30s %d%n", "resting.orders", matching.totalRestingOrders());
        System.out.printf("  %-30s %d%n", "feed.backlog", feed.backlog());

        // ---------- coordinated shutdown ----------
        monitor.shutdownNow();
        shutdown.run();
        System.out.println("\n=== TradePulse terminated cleanly ===");
    }

    private static ShutdownCoordinator.PhasedService phased(String name, PhaseAction action) {
        return new ShutdownCoordinator.PhasedService() {
            @Override public String name() { return name; }
            @Override public void onPhase(int phase) throws Exception { action.run(phase); }
        };
    }

    @FunctionalInterface
    private interface PhaseAction {
        void run(int phase) throws Exception;
    }
}
