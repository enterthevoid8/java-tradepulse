package com.tradepulse.portfolio;

import java.math.BigDecimal;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A cash account guarded by an explicit lock, exposed so TransferService can
 * implement deadlock-free multi-account operations.
 *
 * CONCEPTS: ReentrantLock exposed for lock-ordering protocols; a stable
 * lockOrderKey used to impose a GLOBAL lock acquisition order.
 */
public final class Account {

    private final String id;
    private final ReentrantLock lock = new ReentrantLock();
    private BigDecimal balance;                 // guarded by lock

    public Account(String id, BigDecimal openingBalance) {
        this.id = id;
        this.balance = openingBalance;
    }

    public String id()                { return id; }
    public ReentrantLock lock()       { return lock; }

    /** All mutation happens while holding the lock - enforced by callers. */
    BigDecimal balanceUnsafe()        { assertHeld(); return balance; }
    void creditUnsafe(BigDecimal amt) { assertHeld(); balance = balance.add(amt); }
    void debitUnsafe(BigDecimal amt)  { assertHeld(); balance = balance.subtract(amt); }

    private void assertHeld() {
        if (!lock.isHeldByCurrentThread()) {
            throw new IllegalMonitorStateException("Account " + id + " accessed without its lock");
        }
    }

    public BigDecimal balance() {
        lock.lock();
        try {
            return balance;
        } finally {
            lock.unlock();
        }
    }
}
