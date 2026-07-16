# TradePulse — A Concurrent Trading Platform

A production-grade, **zero-dependency** (pure JDK 21) trading platform built to demonstrate every core Java concurrency concept **in the real-world context where it actually belongs** — not as isolated toy demos, but as load-bearing parts of a working system.

```
client swarm (virtual threads)
      │  submit()
      ▼
┌─────────────────┐   ArrayBlockingQueue (bounded → backpressure at the edge)
│  OrderGateway    │   poison-pill drain-then-stop shutdown
└────────┬────────┘
         ▼
┌─────────────────┐   custom ThreadPoolExecutor (bounded queue, CallerRunsPolicy)
│   RiskEngine     │   CompletableFuture fan-out: fraud ∥ exposure ∥ compliance
│                  │   Semaphore token-bucket rate limiter, orTimeout SLA
└────────┬────────┘
         ▼
┌─────────────────┐   4 single-thread shards, symbol-hashed routing
│ MatchingEngine   │   OrderBook is THREAD-CONFINED → zero locks on the hot path
└────────┬────────┘
         │ Trade events fan out to:
         ├── PositionService      StampedLock optimistic reads
         ├── SettlementService    ConcurrentLinkedQueue + CyclicBarrier phases + cron
         ├── AnalyticsService     dedicated ForkJoinPool + parallel streams
         └── NotificationService  virtual thread per notification (Loom)

MarketDataFeed: raw producer/consumer threads over a hand-rolled
ReentrantLock + dual-Condition bounded buffer.

Startup gated by CountDownLatch · Shutdown phased via Phaser.
```

## Run it

```bash
mvn package && java -jar target/tradepulse-1.0.0.jar
# or without Maven:
find src -name '*.java' > sources.txt
javac -d target/classes @sources.txt
java -cp target/classes com.tradepulse.TradePulseApplication
```

The simulation drives 200 virtual-thread client sessions (~5,000 orders), 5 market-data threads, 12,000 deliberately opposing treasury transfers, then prints analytics, a metrics snapshot, and performs a coordinated 3-phase shutdown. The final treasury line (`sum conserved: 2000000`) is the live proof that the deadlock-avoidance strategies are also *correct*.

## Concept map — where each concurrency tool lives and why

| Concept | Class | Real-world justification |
|---|---|---|
| `Thread`/`Runnable` lifecycle, interrupt, timed `join` | `MarketDataFeed` | Feed handlers are long-lived dedicated threads, not pool tasks |
| Cooperative cancellation (`AtomicBoolean` + interrupt, restoring interrupt status) | `MarketDataFeed` | The only safe way to stop a thread |
| `ReentrantLock` + **two `Condition`s**, spurious-wakeup `while` loop | `BoundedTickBuffer` | Hand-rolled `ArrayBlockingQueue`; why one wait-set (`wait/notifyAll`) is worse |
| Producer–consumer with backpressure | `MarketDataFeed`, `OrderGateway` | Decouple ingest rate from processing rate |
| `ArrayBlockingQueue`, timed `offer`, **poison pill** shutdown | `OrderGateway` | Reject at the edge instead of OOM in the core |
| Custom `ThreadPoolExecutor` (core/max, bounded queue, keep-alive, `CallerRunsPolicy`) | `RiskEngine` | Self-regulating backpressure when saturated |
| `CompletableFuture` (`supplyAsync` on explicit executor, `thenCombine`, `orTimeout`, `exceptionally`) | `RiskEngine` | Pay for the slowest check, not the sum; hard SLA; fail-closed fallback |
| `Semaphore` token bucket (`tryAcquire` = load shedding) | `RateLimiter` | Protect a rate-limited downstream vendor |
| **Thread confinement** / sharded single-writer | `OrderBook` + `MatchingEngine` | How real exchanges get lock-free hot paths (LMAX/actor model) |
| `Executors.newSingleThreadExecutor` as an actor mailbox | `MatchingEngine` | Serialization point per shard |
| Lock ordering (cure #1 for deadlock) | `TransferService.transferOrdered` | A→B and B→A transfers can never circular-wait |
| Timed `tryLock` + jittered backoff (cure #2) | `TransferService.transferWithTryLock` | When a global order can't be imposed |
| `StampedLock` optimistic reads with `validate()` | `PositionService` | Read-dominated position lookups; caveats (non-reentrant, no Conditions) documented |
| `ConcurrentLinkedQueue` (lock-free CAS / Michael–Scott) | `SettlementService` | Producers must never block the matching shard |
| `ScheduledExecutorService` (`scheduleWithFixedDelay` vs `fixedRate`) | `SettlementService`, `RateLimiter` | Cron-in-JVM without overlapping runs |
| `CyclicBarrier` + barrier action | `SettlementService` | Workers advance through validate→net→post in lockstep |
| `CountDownLatch` (one-shot gate) | `StartupCoordinator` | Market opens only when all services are ready |
| `Phaser` (dynamic parties, numbered phases) | `ShutdownCoordinator` | Ordered 3-phase graceful shutdown; `forceTermination` on failure |
| JVM shutdown hooks | `ShutdownCoordinator` | The trigger for the phased teardown |
| ForkJoin `RecursiveTask`, fork-left/compute-right, work stealing | `VwapCalculator` | Divide-and-conquer VWAP; why FJ is CPU-bound only |
| **Dedicated** `ForkJoinPool` (never abuse `commonPool`) | `AnalyticsService` | Isolation from other common-pool users in the JVM |
| Parallel streams (`groupingByConcurrent`) | `AnalyticsService` | Embarrassingly parallel aggregation |
| **Virtual threads** (Loom), thread-per-task for blocking I/O, pinning caveat | `NotificationService`, client swarm in `main` | Thousands of slow sends for near-zero cost |
| `ThreadLocal` correlation IDs + mandatory `remove()` in pools | `CorrelationId`, used across `RiskEngine`/`OrderGateway` | Trace one order across a dozen threads; avoid stale-value bugs and leaks |
| `LongAdder` vs `AtomicLong` vs `volatile` | `Metrics` | The three tools for shared counters/gauges, each with its niche |
| `ConcurrentHashMap` (`computeIfAbsent`, `compute`, `merge`) | `Metrics`, `MarketDataFeed`, `MatchingEngine` | Atomic get-or-create without external locking |
| `CopyOnWriteArrayList` | `MarketDataFeed` listeners | Read-heavy/write-rare registry, iteration without `ConcurrentModificationException` |
| `ThreadLocalRandom` | everywhere randomness is needed | Shared `Random` is a CAS contention point |
| Immutability as thread safety | `Order`, `Trade`, `MarketTick` records | The cheapest concurrency strategy of all |
| `ThreadFactory`, daemon threads, uncaught-exception handlers | `NamedThreadFactory` | Named threads are the difference between 5-minute and 5-hour incidents |
| Two-phase `ExecutorService` shutdown | `Pools.shutdownGracefully` | The javadoc-canonical pattern every service needs |

## Package layout

```
com.tradepulse
├── common        NamedThreadFactory · CorrelationId · Metrics · Pools
├── model         Order · Trade · MarketTick · Side (immutable records)
├── ingestion     BoundedTickBuffer · MarketDataFeed · OrderGateway
├── risk          RiskEngine · RateLimiter
├── matching      MatchingEngine · OrderBook
├── portfolio     Account · TransferService · PositionService
├── settlement    SettlementService
├── analytics     AnalyticsService · VwapCalculator
├── notification  NotificationService
└── lifecycle     StartupCoordinator · ShutdownCoordinator
```

## Design decisions worth defending in an interview

**Why is the order book completely unsynchronized?** Because correctness comes from *architecture*, not locks: the sharded routing guarantees a book is only ever touched by one thread. Confinement beats synchronization whenever you can arrange it — this is the LMAX/Kafka-partition/actor insight.

**Why bounded queues everywhere?** An unbounded queue converts overload into a delayed OOM. Bounded queues surface overload immediately at the edge (`gateway.rejected` in the metrics), where you can shed load, retry, or scale.

**Why `CallerRunsPolicy` on the risk pool?** When the pool saturates, the submitting thread executes the task itself — which slows submission down. The system self-regulates without dropping work.

**Why fail-closed on risk timeout?** In payments/trading, an unverifiable order is a rejected order. `exceptionally` maps both timeouts and errors to rejection.

**Why virtual threads only for notifications and clients, not matching?** Matching is CPU-bound and latency-critical (confinement wins); notifications are massive fan-out blocking I/O (Loom wins). Choosing per-workload is the whole skill.
