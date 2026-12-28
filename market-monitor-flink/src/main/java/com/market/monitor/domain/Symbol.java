package com.market.monitor.domain;

import java.io.Serializable;
import java.util.Objects;

public record Symbol(String value) implements Serializable {

    public Symbol {
        Objects.requireNonNull(value, "symbol must not be null");
        if (value.isBlank()) {
            throw new IllegalArgumentException("symbol must not be blank");
        }
    }
}
