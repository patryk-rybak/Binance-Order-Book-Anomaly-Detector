package com.market.monitor.domain;

import java.io.Serializable;
import java.util.Objects;

public record AskVolume(double value) implements Serializable {

    public AskVolume {
        if (!Double.isFinite(value) || value < 0.0) {
            throw new IllegalArgumentException("ask volume must be finite and non-negative");
        }
    }

    public AskVolume plus(AskVolume other) {
        Objects.requireNonNull(other, "other ask volume must not be null");
        return new AskVolume(value + other.value);
    }
}
