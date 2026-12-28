package com.market.monitor.mapper;

import com.market.monitor.domain.AskVolume;
import com.market.monitor.domain.Symbol;
import com.market.monitor.dto.DepthUpdateDto;
import org.apache.flink.api.java.tuple.Tuple2;

import java.io.Serializable;
import java.util.List;
import java.util.Optional;

public final class AskVolumeMapper implements Serializable {

    public Optional<Tuple2<String, Double>> toSymbolVolume(DepthUpdateDto dto) {
        if (dto == null || dto.symbol() == null || dto.symbol().isBlank() || dto.asks() == null) {
            return Optional.empty();
        }
        try {
            new Symbol(dto.symbol());
        } catch (IllegalArgumentException ignored) {
            return Optional.empty();
        }

        AskVolume total = new AskVolume(0.0);
        for (List<String> ask : dto.asks()) {
            if (ask == null || ask.size() < 2 || ask.get(1) == null) {
                continue;
            }
            try {
                AskVolume quantity = new AskVolume(Double.parseDouble(ask.get(1)));
                total = total.plus(quantity);
            } catch (IllegalArgumentException ignored) {
                // Ignore malformed numeric values and continue.
            }
        }

        return Optional.of(Tuple2.of(dto.symbol(), total.value()));
    }
}
