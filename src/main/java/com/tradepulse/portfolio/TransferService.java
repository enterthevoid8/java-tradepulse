package com.tradepulse.portfolio;

import com.tradepulse.common.Metrics;

import java.math.BigDecimal;
import java.util.concurrent.TimeUnit;

/**
 * Atomic money movement between two accounts - the textbook deadlock scenario:
 * thread A transfers X->Y while thread B transfers Y->X, each grabs its first
 * lock, both wait forever on the second.
 *
 * CONCEPTS - the two industrial cures for deadlock, both implemented:
 *  1. LOCK ORDERING: always acquire locks in a globally consistent order
 *     (here, by account id). Circular wait becomes impossible.
 *  2. tryLock WITH TIMEOUT + BACKOFF: if ordering can't be imposed (locks
 *     acquired in different modules), give up, release everything, retry.
 *     Turns a potential deadlock into a livelock-resistant retry loop.
 */
public final class TransferService {

    /** Strategy 1: total ordering by id - the preferred, deterministic fix. */
    public void transferOrdered(Account from, Account to, BigDecimal amount) {
        Account first  = from.id().compareTo(to.id()) < 0 ? from : to;
        Account second = first == from ? to : from;

        first.lock().lock();
        try {
            second.lock().lock();
            try {
                doTransfer(from, to, amount);
            } finally {
                second.lock().unlock();
            }
        } finally {
            first.lock().unlock();
        }
    }

    /** Strategy 2: timed tryLock with full release + jittered backoff on failure. */
    public boolean transferWithTryLock(Account from, Account to, BigDecimal amount,
                                       long timeout, TimeUnit unit) throws InterruptedException {
        long deadline = System.nanoTime() + unit.toNanos(timeout);
        while (System.nanoTime() < deadline) {
            if (from.lock().tryLock()) {
                try {
                    if (to.lock().tryLock()) {
                        try {
                            doTransfer(from, to, amount);
                            return true;
                        } finally {
                            to.lock().unlock();
                        }
                    }
                } finally {
                    from.lock().unlock();
                }
            }
            Metrics.INSTANCE.increment("transfer.retries");
            // Jittered backoff so two contending threads don't retry in lockstep (livelock).
            TimeUnit.NANOSECONDS.sleep(java.util.concurrent.ThreadLocalRandom.current().nextLong(10_000, 100_000));
        }
        Metrics.INSTANCE.increment("transfer.timeouts");
        return false;
    }

    private void doTransfer(Account from, Account to, BigDecimal amount) {
        if (from.balanceUnsafe().compareTo(amount) < 0) {
            Metrics.INSTANCE.increment("transfer.insufficient");
            return;
        }
        from.debitUnsafe(amount);
        to.creditUnsafe(amount);
        Metrics.INSTANCE.increment("transfer.completed");
    }
}
