package com.tradepulse.model;

import java.math.BigDecimal;

/** Immutable market-data point produced by the feed simulator. */
public record MarketTick(String symbol, BigDecimal price, long epochMs) {}
