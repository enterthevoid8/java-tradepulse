package com.tradepulse.ingestion;

import com.tradepulse.model.MarketTick;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;

/**
 * A hand-rolled bounded blocking buffer. In production you would use
 * ArrayBlockingQueue, but every senior engineer must be able to build one,
 * because this exact structure is what interviews and JDK internals are made of.
 *
 * CONCEPTS:
 *  - ReentrantLock + TWO Condition queues (notFull / notEmpty). With intrinsic
 *    synchronized/wait/notify you get only ONE wait-set, forcing notifyAll()
 *    and waking producers when you meant to wake consumers ("thundering herd").
 *  - The while-loop around await(): guards against SPURIOUS WAKEUPS and against
 *    the condition being re-invalidated between signal and wake-up.
 *  - lock() in try/finally: the lock MUST be released on every path.
 *  - Timed poll to make consumers interruptible and shutdown-friendly.
 */
public final class BoundedTickBuffer {

    private final Deque<MarketTick> buffer = new ArrayDeque<>();
    private final int capacity;

    private final ReentrantLock lock = new ReentrantLock(/* fair = */ false);
    private final Condition notFull  = lock.newCondition();
    private final Condition notEmpty = lock.newCondition();

    public BoundedTickBuffer(int capacity) {
        this.capacity = capacity;
    }

    /** Blocks the producer while the buffer is full (backpressure). */
    public void put(MarketTick tick) throws InterruptedException {
        lock.lock();
        try {
            while (buffer.size() == capacity) {   // while, never if
                notFull.await();
            }
            buffer.addLast(tick);
            notEmpty.signal();                    // wake exactly one consumer
        } finally {
            lock.unlock();
        }
    }

    /** Returns null on timeout so consumers can periodically check shutdown flags. */
    public MarketTick poll(long timeout, TimeUnit unit) throws InterruptedException {
        lock.lock();
        try {
            long nanos = unit.toNanos(timeout);
            while (buffer.isEmpty()) {
                if (nanos <= 0) return null;
                nanos = notEmpty.awaitNanos(nanos);
            }
            MarketTick tick = buffer.pollFirst();
            notFull.signal();
            return tick;
        } finally {
            lock.unlock();
        }
    }

    public int size() {
        lock.lock();
        try {
            return buffer.size();
        } finally {
            lock.unlock();
        }
    }
}
