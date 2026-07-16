package com.tradepulse.portfolio;

import com.tradepulse.model.Side;
import com.tradepulse.model.Trade;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.locks.StampedLock;

/**
 * Live positions per (account, symbol). Reads (dashboards, risk snapshots)
 * outnumber writes (fills) 100:1 - the exact profile StampedLock was built for.
 *
 * CONCEPTS:
 *  - StampedLock OPTIMISTIC READ: read with no lock at all, then validate()
 *    the stamp; only if a writer intervened do we fall back to a real read
 *    lock. On a read-dominated workload this is dramatically faster than
 *    ReentrantReadWriteLock because uncontended reads touch no shared state.
 *  - Classic caveats encoded here: StampedLock is NOT reentrant, has no
 *    Conditions, and optimistic sections must read into locals and never
 *    make decisions on possibly-torn state before validate().
 */
public final class PositionService {

    private final StampedLock sl = new StampedLock();
    private final Map<String, Long> positions = new HashMap<>();          // guarded by sl
    private final Map<String, BigDecimal> realizedNotional = new HashMap<>();

    public void apply(Trade trade) {
        long stamp = sl.writeLock();
        try {
            update(trade.buyAccount(), trade.symbol(), trade.quantity(), Side.BUY);
            update(trade.sellAccount(), trade.symbol(), trade.quantity(), Side.SELL);
            realizedNotional.merge(trade.symbol(), trade.notional(), BigDecimal::add);
        } finally {
            sl.unlockWrite(stamp);
        }
    }

    private void update(String account, String symbol, long qty, Side side) {
        positions.merge(account + "|" + symbol, side == Side.BUY ? qty : -qty, Long::sum);
    }

    /** Optimistic read - the hot path. */
    public long position(String account, String symbol) {
        String key = account + "|" + symbol;
        long stamp = sl.tryOptimisticRead();
        Long value = positions.get(key);                 // read WITHOUT any lock
        if (!sl.validate(stamp)) {                       // did a writer sneak in?
            stamp = sl.readLock();                       // rare slow path
            try {
                value = positions.get(key);
            } finally {
                sl.unlockRead(stamp);
            }
        }
        return value == null ? 0 : value;
    }

    public BigDecimal notionalTraded(String symbol) {
        long stamp = sl.readLock();
        try {
            return realizedNotional.getOrDefault(symbol, BigDecimal.ZERO);
        } finally {
            sl.unlockRead(stamp);
        }
    }
}
