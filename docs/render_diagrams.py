#!/usr/bin/env python3
"""Generate docs/architecture.svg and docs/data-flow.svg."""

from __future__ import annotations

from html import escape
from pathlib import Path

W = 960
M = 28
CENTER = W // 2

INK = "#111827"
SECONDARY = "#4B5563"
MUTED = "#6B7280"
RULE = "#D1D5DB"
BORDER = "#374151"
WHITE = "#FFFFFF"
BACKGROUND = "#F2F4F7"
PANEL_FILL = "#E8EBF0"
EXTERNAL_FILL = "#FFFFFF"

MONO = "ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, 'Liberation Mono', monospace"


def esc(value: str) -> str:
    return escape(value, quote=True)


def text(
    x: float,
    y: float,
    value: str,
    *,
    size: float = 10,
    fill: str = INK,
    weight: str = "normal",
    anchor: str = "start",
    letter_spacing: float | None = None,
) -> str:
    attrs = [
        f'x="{x}"',
        f'y="{y}"',
        f'font-size="{size}"',
        f'fill="{fill}"',
        f'font-weight="{weight}"',
        f'text-anchor="{anchor}"',
    ]
    if letter_spacing is not None:
        attrs.append(f'letter-spacing="{letter_spacing}"')
    return f"<text {' '.join(attrs)}>{esc(value)}</text>"


def line(
    x1: float,
    y1: float,
    x2: float,
    y2: float,
    *,
    stroke: str = INK,
    width: float = 1.25,
    dash: str | None = None,
    marker: bool = False,
) -> str:
    attrs = [
        f'x1="{x1}"',
        f'y1="{y1}"',
        f'x2="{x2}"',
        f'y2="{y2}"',
        f'stroke="{stroke}"',
        f'stroke-width="{width}"',
        'stroke-linecap="square"',
    ]
    if dash:
        attrs.append(f'stroke-dasharray="{dash}"')
    if marker:
        attrs.append('marker-end="url(#arrow)"')
    return f"<line {' '.join(attrs)}/>"


def rect(
    x: float,
    y: float,
    w: float,
    h: float,
    *,
    fill: str = WHITE,
    stroke: str = BORDER,
    width: float = 1,
    dash: str | None = None,
) -> str:
    attrs = [
        f'x="{x}"',
        f'y="{y}"',
        f'width="{w}"',
        f'height="{h}"',
        f'fill="{fill}"',
        f'stroke="{stroke}"',
        f'stroke-width="{width}"',
    ]
    if dash:
        attrs.append(f'stroke-dasharray="{dash}"')
    return f"<rect {' '.join(attrs)}/>"


def header(subtitle: str, right: str) -> list[str]:
    return [
        text(M, 32, "Binance Order Book Anomaly Detector", size=15, weight="bold"),
        text(M, 50, subtitle, size=9.8, fill=MUTED, letter_spacing=0.4),
        text(W - M, 50, right, size=9.8, fill=MUTED, anchor="end"),
        line(M, 62, W - M, 62, stroke=RULE, width=1),
    ]


def external_box(
    x: float,
    y: float,
    w: float,
    title: str,
    subtitle: str,
    *,
    h: float = 44,
    title_size: float = 11.5,
    subtitle_size: float = 9.4,
) -> list[str]:
    return [
        rect(x, y, w, h, fill=EXTERNAL_FILL, stroke="#6B7280", dash="4 3"),
        text(x + w / 2, y + h / 2 - 4, title, size=title_size, weight="bold", anchor="middle"),
        text(x + w / 2, y + h / 2 + 12, subtitle, size=subtitle_size, fill=SECONDARY, anchor="middle"),
    ]


def simple_box(
    x: float,
    y: float,
    w: float,
    h: float,
    title: str,
    right: str = "",
    *,
    fill: str = WHITE,
    title_size: float = 11.5,
    right_size: float = 9.4,
) -> list[str]:
    baseline = y + h / 2 + title_size * 0.32
    parts = [
        rect(x, y, w, h, fill=fill),
        text(x + 12, baseline, title, size=title_size, weight="bold"),
    ]
    if right:
        parts.append(text(x + w - 12, baseline, right, size=right_size, fill=SECONDARY, anchor="end"))
    return parts


def arrow_label(
    x: float,
    mid_y: float,
    labels: list[str],
    *,
    offset: float = 10,
    size: float = 9.4,
    line_height: float = 12,
) -> list[str]:
    first = mid_y - (len(labels) - 1) * line_height / 2 + size * 0.34
    return [
        text(x + offset, first + line_height * index, value, size=size, fill=SECONDARY)
        for index, value in enumerate(labels)
    ]


def flow_node(
    x: float,
    y: float,
    w: float,
    h: float,
    name: str,
    pattern: str,
    *,
    name_size: float = 12.0,
    pattern_size: float = 10.8,
    name_offset: float = 19,
    pattern_offset: float = 36,
) -> list[str]:
    return [
        rect(x, y, w, h, stroke="#6B7280"),
        text(x + 10, y + name_offset, name, size=name_size),
        text(x + 10, y + pattern_offset, pattern, size=pattern_size, fill=SECONDARY),
    ]


def horizontal_lane(
    x: float,
    y: float,
    w: float,
    title: str,
    right: str,
    nodes: list[tuple[str, str]],
    *,
    footer_left: str = "",
    footer_right: str = "",
) -> tuple[list[str], float]:
    nodes_top = y + 32
    node_h = 50
    nodes_bottom = nodes_top + node_h
    has_footer = bool(footer_left or footer_right)
    if has_footer:
        divider_y = nodes_bottom + 10
        footer_baseline = divider_y + 18
        h = footer_baseline - y + 14
    else:
        divider_y = 0
        footer_baseline = 0
        h = nodes_bottom - y + 14

    parts = [
        rect(x, y, w, h, fill=WHITE),
        text(x + 12, y + 20, title, size=13.5, weight="bold"),
        text(x + w - 12, y + 20, right, size=11.0, fill=SECONDARY, anchor="end"),
    ]
    inner_x = x + 12
    inner_w = w - 24
    node_w = 206
    gap = (inner_w - node_w * len(nodes)) / (len(nodes) - 1)
    for index, (name, pattern) in enumerate(nodes):
        nx = inner_x + index * (node_w + gap)
        parts.extend(flow_node(nx, nodes_top, node_w, node_h, name, pattern))
        if index < len(nodes) - 1:
            parts.append(
                line(
                    nx + node_w,
                    nodes_top + node_h / 2,
                    nx + node_w + gap - 1,
                    nodes_top + node_h / 2,
                    stroke=SECONDARY,
                    marker=True,
                )
            )

    if has_footer:
        parts.append(line(x + 12, divider_y, x + w - 12, divider_y, stroke=RULE, width=1))
        if footer_left:
            parts.append(text(x + 12, footer_baseline, footer_left, size=11.2, fill=SECONDARY))
        if footer_right:
            parts.append(text(x + w - 12, footer_baseline, footer_right, size=11.2, fill=SECONDARY, anchor="end"))
    return parts, h


def vertical_lane(
    x: float,
    y: float,
    w: float,
    title: str,
    right: str,
    chain: list[tuple[str, str]],
    footers: list[tuple[str, str]],
    *,
    height: float | None = None,
) -> tuple[list[str], float]:
    node_x = x + 12
    node_w = w - 24
    node_h = 46
    gap = 14
    start_y = y + 32
    last_bottom = start_y + len(chain) * node_h + (len(chain) - 1) * gap
    if footers:
        divider_y = last_bottom + 10
        footer_baseline = divider_y + 18
        needed_h = footer_baseline + 16 * (len(footers) - 1) - y + 14
    else:
        divider_y = 0
        footer_baseline = 0
        needed_h = last_bottom - y + 14
    h = height if height is not None else needed_h

    parts = [
        rect(x, y, w, h, fill=WHITE),
        text(x + 12, y + 20, title, size=13.5, weight="bold"),
        text(x + w - 12, y + 20, right, size=10.8, fill=SECONDARY, anchor="end"),
    ]
    center_x = x + w / 2
    for index, (name, pattern) in enumerate(chain):
        ny = start_y + index * (node_h + gap)
        parts.extend(flow_node(node_x, ny, node_w, node_h, name, pattern))
        if index < len(chain) - 1:
            parts.append(line(center_x, ny + node_h, center_x, ny + node_h + gap - 1, stroke=SECONDARY, marker=True))
    if footers:
        parts.append(line(x + 12, divider_y, x + w - 12, divider_y, stroke=RULE, width=1))
        for index, (name, pattern) in enumerate(footers):
            baseline = footer_baseline + 16 * index
            parts.append(text(x + 12, baseline, name, size=11.2, fill=INK))
            parts.append(text(x + w - 12, baseline, pattern, size=11.0, fill=SECONDARY, anchor="end"))
    return parts, h


def wrap_svg(elements: list[str], width: int, height: int, aria: str, title: str) -> str:
    body = "\n  ".join(elements)
    return f'''<?xml version="1.0" encoding="UTF-8"?>
<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" role="img" aria-label="{esc(aria)}">
  <title>{esc(title)}</title>
  <defs>
    <marker id="arrow" viewBox="0 0 8 8" refX="8" refY="4" markerWidth="7" markerHeight="7" orient="auto-start-reverse">
      <path d="M0,0 L8,4 L0,8 Z" fill="{INK}"/>
    </marker>
  </defs>
  <rect width="{width}" height="{height}" fill="{BACKGROUND}"/>
  <g font-family="{MONO}">
  {body}
  </g>
</svg>
'''


def build_architecture() -> str:
    elements = header("RUNTIME ARCHITECTURE · DOCKER COMPOSE", "runtime view")
    gap = 34

    y = 82
    elements.extend(
        external_box(
            CENTER - 230,
            y,
            460,
            "Binance WebSocket",
            "stream.binance.com:9443 · @depth@100ms · btcusdt, ethusdt",
        )
    )
    cursor = y + 44

    producer_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, producer_y, marker=True))
    elements.extend(arrow_label(CENTER, (cursor + producer_y) / 2, ["WSS"]))
    elements.extend(simple_box(CENTER - 230, producer_y, 460, 44, "binance-producer", "Python 3.11"))
    cursor = producer_y + 44

    raw_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, raw_y, marker=True))
    elements.extend(arrow_label(CENTER, (cursor + raw_y) / 2, ["publish · key = symbol"]))
    elements.extend(
        simple_box(
            CENTER - 260,
            raw_y,
            520,
            44,
            "kafka · raw_orderbook_diff",
            "2 partitions · key = symbol",
            fill=PANEL_FILL,
        )
    )
    cursor = raw_y + 44

    flink_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, flink_y, marker=True))
    elements.extend(arrow_label(CENTER, (cursor + flink_y) / 2, ["consume latest", "flink-anomaly-group"]))
    elements.extend(
        simple_box(
            CENTER - 340,
            flink_y,
            680,
            44,
            "Flink 1.19.1 · AnomalyDetectorJob",
            "5s window · alert > threshold",
        )
    )
    cursor = flink_y + 44

    alerts_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, alerts_y, marker=True))
    elements.extend(arrow_label(CENTER, (cursor + alerts_y) / 2, ["publish · key = symbol"]))
    elements.extend(
        simple_box(
            CENTER - 260,
            alerts_y,
            520,
            44,
            "kafka · anomaly_alerts",
            "2 partitions · key = symbol",
            fill=PANEL_FILL,
        )
    )
    cursor = alerts_y + 44

    branch_gap = 54
    bus_y = cursor + 16
    consumers_y = cursor + branch_gap
    left_x, right_x, box_w = 40, 520, 400
    left_cx, right_cx = left_x + box_w / 2, right_x + box_w / 2

    elements.append(line(CENTER, cursor, CENTER, bus_y))
    elements.append(line(left_cx, bus_y, right_cx, bus_y))
    elements.append(line(left_cx, bus_y, left_cx, consumers_y, marker=True))
    elements.append(line(right_cx, bus_y, right_cx, consumers_y, marker=True))
    elements.append(text(left_cx + 8, bus_y + 16, "consume latest", size=9.4, fill=SECONDARY))
    elements.append(text(left_cx + 8, bus_y + 29, "telegram-notifier-group", size=9.4, fill=SECONDARY))
    elements.append(text(right_cx + 8, bus_y + 16, "consume latest", size=9.4, fill=SECONDARY))
    elements.append(text(right_cx + 8, bus_y + 29, "alert-db-writer-group", size=9.4, fill=SECONDARY))
    elements.extend(simple_box(left_x, consumers_y, box_w, 44, "telegram-notifier", "Python 3.11"))
    elements.extend(simple_box(right_x, consumers_y, box_w, 44, "alert-db-writer", "Python 3.11"))
    cursor = consumers_y + 44

    sink_y = cursor + 38
    elements.append(line(left_cx, cursor, left_cx, sink_y, marker=True))
    elements.extend(arrow_label(left_cx, (cursor + sink_y) / 2, ["HTTPS · sendMessage"]))
    elements.extend(
        external_box(
            left_x,
            sink_y,
            box_w,
            "Telegram Bot API",
            "api.telegram.org · sendMessage",
        )
    )

    elements.append(line(right_cx, cursor, right_cx, sink_y, marker=True))
    elements.extend(arrow_label(right_cx, (cursor + sink_y) / 2, ["INSERT · commit per message"]))
    elements.extend(
        simple_box(
            right_x,
            sink_y,
            box_w,
            44,
            "PostgreSQL 16 · market_alerts",
            "postgres-data",
            fill=PANEL_FILL,
        )
    )

    height = int(sink_y + 44 + 28)
    return wrap_svg(
        elements,
        W,
        height,
        "Runtime architecture of Binance Order Book Anomaly Detector",
        "Binance Order Book Anomaly Detector — runtime architecture",
    )


def build_data_flow() -> str:
    elements = header("DATA FLOW · COMPONENT ROLES AND PATTERNS", "logical view · Kafka boundaries")
    gap = 34
    label_size = 11.2

    y = 82
    elements.extend(
        external_box(
            CENTER - 250,
            y,
            500,
            "Binance diffDepth frame",
            "JSON: symbol · bids · asks · eventTime",
            h=46,
            title_size=13,
            subtitle_size=11.0,
        )
    )
    cursor = y + 46

    producer_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, producer_y, marker=True))
    elements.extend(
        arrow_label(
            CENTER,
            (cursor + producer_y) / 2,
            ["raw WebSocket frame"],
            size=label_size,
            line_height=14,
        )
    )
    producer_lane, producer_h = horizontal_lane(
        M,
        producer_y,
        W - 2 * M,
        "binance-producer",
        "producer/",
        [
            ("BinanceDepthGateway", "Gateway"),
            ("DepthIngestService", "Service Layer"),
            ("DepthUpdateMapper", "Mapper"),
            ("KafkaDepthGateway", "Gateway"),
        ],
    )
    elements.extend(producer_lane)
    cursor = producer_y + producer_h

    raw_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, raw_y, marker=True))
    elements.extend(
        arrow_label(
            CENTER,
            (cursor + raw_y) / 2,
            ["publish · key = symbol"],
            size=label_size,
            line_height=14,
        )
    )
    elements.extend(
        simple_box(
            M,
            raw_y,
            W - 2 * M,
            44,
            "kafka · raw_orderbook_diff",
            "DepthUpdateDto · Data Transfer Object · 2 partitions · key = symbol",
            fill=PANEL_FILL,
            title_size=13,
            right_size=11.0,
        )
    )
    cursor = raw_y + 44

    flink_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, flink_y, marker=True))
    elements.extend(
        arrow_label(
            CENTER,
            (cursor + flink_y) / 2,
            ["consume latest · flink-anomaly-group"],
            size=label_size,
            line_height=14,
        )
    )
    flink_lane, flink_h = horizontal_lane(
        M,
        flink_y,
        W - 2 * M,
        "Flink 1.19.1 · AnomalyDetectorJob",
        "market-monitor-flink/",
        [
            ("DepthUpdateMessageMapper", "Mapper"),
            ("AskVolumeMapper", "Mapper"),
            ("AlertEvaluator", "Transaction Script"),
            ("AlertDtoMapper", "Mapper"),
        ],
        footer_left="Value Objects: AlertId · Symbol · AskVolume · TimeWindow · AlertThreshold",
        footer_right="Identity Field: AlertId -> AlertDto.id",
    )
    elements.extend(flink_lane)
    cursor = flink_y + flink_h

    alerts_y = cursor + gap
    elements.append(line(CENTER, cursor, CENTER, alerts_y, marker=True))
    elements.extend(
        arrow_label(
            CENTER,
            (cursor + alerts_y) / 2,
            ["publish · key = symbol"],
            size=label_size,
            line_height=14,
        )
    )
    elements.extend(
        simple_box(
            M,
            alerts_y,
            W - 2 * M,
            44,
            "kafka · anomaly_alerts",
            "AlertDto · Data Transfer Object · 2 partitions · key = symbol",
            fill=PANEL_FILL,
            title_size=13,
            right_size=11.0,
        )
    )
    cursor = alerts_y + 44

    branch_gap = 52
    bus_y = cursor + 16
    consumers_y = cursor + branch_gap
    left_x, right_x, box_w = M, W - M - 440, 440
    left_cx, right_cx = left_x + box_w / 2, right_x + box_w / 2

    elements.append(line(CENTER, cursor, CENTER, bus_y))
    elements.append(line(left_cx, bus_y, right_cx, bus_y))
    elements.append(line(left_cx, bus_y, left_cx, consumers_y, marker=True))
    elements.append(line(right_cx, bus_y, right_cx, consumers_y, marker=True))
    elements.append(text(left_cx + 8, bus_y + 21, "consume latest", size=label_size, fill=SECONDARY))
    elements.append(text(right_cx + 8, bus_y + 21, "consume latest", size=label_size, fill=SECONDARY))

    notifier_lane, notifier_h = vertical_lane(
        left_x,
        consumers_y,
        box_w,
        "telegram-notifier",
        "notifier/ · telegram-notifier-group",
        [
            ("AlertDtoMapper", "Mapper"),
            ("NotifyAlertService", "Service Layer"),
            ("TelegramMessageMapper", "Mapper"),
            ("TelegramGateway", "Separated Interface"),
        ],
        [
            ("HttpTelegramGateway", "Gateway"),
            ("NullTelegramGateway", "Special Case"),
            ("StubTelegramGateway (tests)", "Service Stub"),
        ],
    )
    db_lane, db_h = vertical_lane(
        right_x,
        consumers_y,
        box_w,
        "alert-db-writer",
        "alert-db-writer/ · alert-db-writer-group",
        [
            ("AlertDtoMapper", "Mapper"),
            ("PersistAlertService", "Service Layer"),
            ("AlertRowMapper", "Mapper"),
            ("MarketAlertTableGateway", "Table Data Gateway"),
        ],
        [
            ("market_alerts.id UUID PK", "Identity Field"),
        ],
    )
    lane_h = max(notifier_h, db_h)
    if lane_h > notifier_h:
        notifier_lane, _ = vertical_lane(
            left_x,
            consumers_y,
            box_w,
            "telegram-notifier",
            "notifier/ · telegram-notifier-group",
            [
                ("AlertDtoMapper", "Mapper"),
                ("NotifyAlertService", "Service Layer"),
                ("TelegramMessageMapper", "Mapper"),
                ("TelegramGateway", "Separated Interface"),
            ],
            [
                ("HttpTelegramGateway", "Gateway"),
                ("NullTelegramGateway", "Special Case"),
                ("StubTelegramGateway (tests)", "Service Stub"),
            ],
            height=lane_h,
        )
    if lane_h > db_h:
        db_lane, _ = vertical_lane(
            right_x,
            consumers_y,
            box_w,
            "alert-db-writer",
            "alert-db-writer/ · alert-db-writer-group",
            [
                ("AlertDtoMapper", "Mapper"),
                ("PersistAlertService", "Service Layer"),
                ("AlertRowMapper", "Mapper"),
                ("MarketAlertTableGateway", "Table Data Gateway"),
            ],
            [
                ("market_alerts.id UUID PK", "Identity Field"),
            ],
            height=lane_h,
        )
    elements.extend(notifier_lane)
    elements.extend(db_lane)
    cursor = consumers_y + lane_h

    sink_y = cursor + 40
    elements.append(line(left_cx, cursor, left_cx, sink_y, marker=True))
    elements.extend(
        arrow_label(
            left_cx,
            (cursor + sink_y) / 2,
            ["HTTPS · sendMessage"],
            size=label_size,
            line_height=14,
        )
    )
    elements.extend(
        external_box(
            left_x,
            sink_y,
            box_w,
            "Telegram Bot API",
            "api.telegram.org · sendMessage",
            h=44,
            title_size=13,
            subtitle_size=11.0,
        )
    )

    elements.append(line(right_cx, cursor, right_cx, sink_y, marker=True))
    elements.extend(
        arrow_label(
            right_cx,
            (cursor + sink_y) / 2,
            ["INSERT · commit per message"],
            size=label_size,
            line_height=14,
        )
    )
    elements.extend(
        simple_box(
            right_x,
            sink_y,
            box_w,
            44,
            "PostgreSQL 16 · market_alerts",
            "postgres-data",
            fill=PANEL_FILL,
            title_size=13,
            right_size=11.0,
        )
    )

    height = int(sink_y + 44 + 28)
    return wrap_svg(
        elements,
        W,
        height,
        "Data flow and pattern placement for Binance Order Book Anomaly Detector",
        "Binance Order Book Anomaly Detector — data flow and patterns",
    )


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    docs = root / "docs"
    (docs / "architecture.svg").write_text(build_architecture(), encoding="utf-8")
    (docs / "data-flow.svg").write_text(build_data_flow(), encoding="utf-8")
    print("wrote docs/architecture.svg and docs/data-flow.svg")


if __name__ == "__main__":
    main()
