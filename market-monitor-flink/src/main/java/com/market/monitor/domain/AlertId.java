package com.market.monitor.domain;

import java.io.Serializable;
import java.util.Objects;
import java.util.UUID;

public record AlertId(UUID value) implements Serializable {

    public AlertId {
        Objects.requireNonNull(value, "alert id must not be null");
    }

    public static AlertId generate() {
        return new AlertId(UUID.randomUUID());
    }

    public String asString() {
        return value.toString();
    }
}
