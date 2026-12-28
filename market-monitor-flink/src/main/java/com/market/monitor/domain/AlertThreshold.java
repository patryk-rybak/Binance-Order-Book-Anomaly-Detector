package com.market.monitor.domain;

import java.io.Serializable;

public record AlertThreshold(double value) implements Serializable {

    public AlertThreshold {
        if (!Double.isFinite(value) || value <= 0.0) {
            throw new IllegalArgumentException("alert threshold must be finite and positive");
        }
    }
}
