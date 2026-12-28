package com.market.monitor.service;

import com.market.monitor.domain.AlertCandidate;
import com.market.monitor.domain.AlertId;
import com.market.monitor.domain.AlertThreshold;
import com.market.monitor.domain.AskVolume;
import com.market.monitor.domain.Symbol;
import com.market.monitor.domain.TimeWindow;

import java.io.Serializable;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

public final class AlertEvaluator implements Serializable {

    public Optional<AlertCandidate> evaluate(
            Symbol symbol,
            TimeWindow window,
            AskVolume totalAskVolume,
            AlertThreshold threshold
    ) {
        Objects.requireNonNull(symbol, "symbol must not be null");
        Objects.requireNonNull(window, "window must not be null");
        Objects.requireNonNull(totalAskVolume, "total ask volume must not be null");
        Objects.requireNonNull(threshold, "threshold must not be null");

        if (totalAskVolume.value() <= threshold.value()) {
            return Optional.empty();
        }

        double score = totalAskVolume.value() / threshold.value();
        String description = String.format(
                "High ask volume on %s in %ds window",
                symbol.value(),
                window.durationSeconds()
        );
        AlertCandidate candidate = new AlertCandidate(
                AlertId.generate(),
                symbol,
                window,
                totalAskVolume,
                threshold,
                score,
                description,
                Instant.now()
        );
        return Optional.of(candidate);
    }
}
