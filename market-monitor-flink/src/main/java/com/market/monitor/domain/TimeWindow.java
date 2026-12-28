package com.market.monitor.domain;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public record TimeWindow(Instant start, Instant end) implements Serializable {

    public TimeWindow {
        Objects.requireNonNull(start, "window start must not be null");
        Objects.requireNonNull(end, "window end must not be null");
        if (!end.isAfter(start)) {
            throw new IllegalArgumentException("window end must be after start");
        }
    }

    public long durationSeconds() {
        return Duration.between(start, end).getSeconds();
    }
}
