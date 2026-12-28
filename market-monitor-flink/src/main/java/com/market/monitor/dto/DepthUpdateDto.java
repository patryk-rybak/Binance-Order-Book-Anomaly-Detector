package com.market.monitor.dto;

import java.util.List;

public record DepthUpdateDto(
        String eventType,
        Long eventTime,
        String symbol,
        Long firstUpdateId,
        Long finalUpdateId,
        List<List<String>> bids,
        List<List<String>> asks,
        Long ingestTs,
        String source
) {
}
