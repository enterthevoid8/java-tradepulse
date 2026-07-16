package com.tradepulse.model;

import java.math.BigDecimal;
import java.time.Instant;

/** Immutable fill event - safe to hand to any number of consumer threads. */
public record Trade(
        long id,
        String symbol,
        String buyAccount,
        String sellAccount,
        BigDecimal price,
        long quantity,
        Instant executedAt) {

    public BigDecimal notional() {
        return price.multiply(BigDecimal.valueOf(quantity));
    }
}
