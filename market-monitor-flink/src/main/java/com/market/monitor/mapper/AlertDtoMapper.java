package com.market.monitor.mapper;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.market.monitor.domain.AlertCandidate;
import com.market.monitor.dto.AlertDto;

import java.io.Serializable;
import java.util.Objects;

public final class AlertDtoMapper implements Serializable {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public AlertDto toDto(AlertCandidate candidate) {
        Objects.requireNonNull(candidate, "alert candidate must not be null");
        double totalAskVolume = candidate.totalAskVolume().value();
        return new AlertDto(
                candidate.id().asString(),
                candidate.symbol().value(),
                candidate.window().start().toString(),
                candidate.window().end().toString(),
                totalAskVolume,
                totalAskVolume,
                candidate.threshold().value(),
                "ASK",
                candidate.score(),
                candidate.description(),
                candidate.createdAt().toString()
        );
    }

    public String toJson(AlertDto dto) {
        Objects.requireNonNull(dto, "alert DTO must not be null");
        try {
            return OBJECT_MAPPER.writeValueAsString(dto);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Failed to serialize alert DTO", e);
        }
    }
}
