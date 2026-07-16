package com.tradepulse.analytics;

import com.tradepulse.model.Trade;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.util.List;
import java.util.concurrent.RecursiveTask;

/**
 * Volume-Weighted Average Price over a trade window via divide-and-conquer.
 *
 * CONCEPTS:
 *  - ForkJoin RecursiveTask: split until below THRESHOLD, fork the left half,
 *    COMPUTE the right half on the current thread (never fork both - wastes
 *    the current worker), then join.
 *  - Work-stealing: idle FJ workers steal from the deque tails of busy ones,
 *    which is why fork/join scales for irregular recursive workloads where a
 *    fixed pool would leave threads idle.
 *  - Fork/Join is for CPU-BOUND work only: a blocking call inside compute()
 *    starves the small worker pool (that is what ManagedBlocker exists for).
 */
public final class VwapCalculator extends RecursiveTask<VwapCalculator.Accumulation> {

    public record Accumulation(BigDecimal notional, long volume) {
        Accumulation merge(Accumulation other) {
            return new Accumulation(notional.add(other.notional), volume + other.volume);
        }
        public BigDecimal vwap() {
            return volume == 0 ? BigDecimal.ZERO
                    : notional.divide(BigDecimal.valueOf(volume), 4, RoundingMode.HALF_UP);
        }
    }

    private static final int THRESHOLD = 512;
    private final List<Trade> trades;
    private final int from, to;

    public VwapCalculator(List<Trade> trades) { this(trades, 0, trades.size()); }

    private VwapCalculator(List<Trade> trades, int from, int to) {
        this.trades = trades;
        this.from = from;
        this.to = to;
    }

    @Override
    protected Accumulation compute() {
        if (to - from <= THRESHOLD) {
            BigDecimal notional = BigDecimal.ZERO;
            long volume = 0;
            for (int i = from; i < to; i++) {
                Trade t = trades.get(i);
                notional = notional.add(t.notional());
                volume += t.quantity();
            }
            return new Accumulation(notional, volume);
        }
        int mid = (from + to) >>> 1;
        VwapCalculator left = new VwapCalculator(trades, from, mid);
        VwapCalculator right = new VwapCalculator(trades, mid, to);
        left.fork();                                   // hand left half to the pool
        Accumulation rightResult = right.compute();    // do right half ourselves
        return left.join().merge(rightResult);
    }
}
