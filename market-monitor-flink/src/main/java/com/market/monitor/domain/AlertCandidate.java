package com.market.monitor.domain;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;

public record AlertCandidate(
        AlertId id,
        Symbol symbol,
        TimeWindow window,
        AskVolume totalAskVolume,
        AlertThreshold threshold,
        double score,
        String description,
        Instant createdAt
) implements Serializable {

    public AlertCandidate {
        Objects.requireNonNull(id, "alert id must not be null");
        Objects.requireNonNull(symbol, "symbol must not be null");
        Objects.requireNonNull(window, "window must not be null");
        Objects.requireNonNull(totalAskVolume, "total ask volume must not be null");
        Objects.requireNonNull(threshold, "threshold must not be null");
        if (!Double.isFinite(score) || score < 0.0) {
            throw new IllegalArgumentException("score must be finite and non-negative");
        }
        Objects.requireNonNull(description, "description must not be null");
        Objects.requireNonNull(createdAt, "createdAt must not be null");
    }
}
