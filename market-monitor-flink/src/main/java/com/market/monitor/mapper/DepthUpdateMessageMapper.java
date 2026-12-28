package com.market.monitor.mapper;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.market.monitor.dto.DepthUpdateDto;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

public final class DepthUpdateMessageMapper implements Serializable {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    public Optional<DepthUpdateDto> fromJson(String jsonString) {
        if (jsonString == null || jsonString.isBlank()) {
            return Optional.empty();
        }
        try {
            JsonNode node = OBJECT_MAPPER.readTree(jsonString);
            if (node == null || !node.isObject()) {
                return Optional.empty();
            }

            JsonNode symbolNode = node.get("symbol");
            JsonNode asksNode = node.get("asks");
            if (symbolNode == null || symbolNode.isNull() || symbolNode.asText().isBlank()
                    || asksNode == null || !asksNode.isArray()) {
                return Optional.empty();
            }

            return Optional.of(new DepthUpdateDto(
                    textOrNull(node.get("eventType")),
                    longOrNull(node.get("eventTime")),
                    symbolNode.asText(),
                    longOrNull(node.get("firstUpdateId")),
                    longOrNull(node.get("finalUpdateId")),
                    parseLevels(node.get("bids")),
                    parseLevels(asksNode),
                    longOrNull(node.get("ingestTs")),
                    textOrNull(node.get("source"))
            ));
        } catch (Exception ignored) {
            return Optional.empty();
        }
    }

    private static List<List<String>> parseLevels(JsonNode levelsNode) {
        List<List<String>> levels = new ArrayList<>();
        if (levelsNode == null || !levelsNode.isArray()) {
            return levels;
        }
        for (JsonNode level : levelsNode) {
            if (level == null || !level.isArray() || level.size() < 2) {
                continue;
            }
            List<String> values = new ArrayList<>(2);
            values.add(level.get(0).asText());
            values.add(level.get(1).asText());
            levels.add(values);
        }
        return levels;
    }

    private static String textOrNull(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        return node.asText();
    }

    private static Long longOrNull(JsonNode node) {
        if (node == null || node.isNull()) {
            return null;
        }
        if (node.isNumber()) {
            return node.asLong();
        }
        try {
            return Long.parseLong(node.asText());
        } catch (NumberFormatException ignored) {
            return null;
        }
    }
}
