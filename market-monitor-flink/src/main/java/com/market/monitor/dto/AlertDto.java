package com.market.monitor.dto;

public record AlertDto(
        String id,
        String symbol,
        String windowStart,
        String windowEnd,
        double totalAskVolume,
        double notionalUsdt,
        double threshold,
        String suspiciousSide,
        double score,
        String description,
        String createdAt
) {
}
