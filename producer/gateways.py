import asyncio
import json
import logging
from typing import AsyncIterator, Callable, List

import websockets
from kafka import KafkaProducer

from dtos import DepthUpdateDto
from mappers import DepthUpdateMapper

logger = logging.getLogger("binance-depth-producer")

BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"


class BinanceDepthGateway:
    def __init__(self, symbols: List[str], depth_speed: str, reconnect_delay_sec: float) -> None:
        self.ws_url = self._build_stream_url(symbols, depth_speed)
        self.reconnect_delay_sec = reconnect_delay_sec

    @staticmethod
    def _build_stream_url(symbols: List[str], depth_speed: str) -> str:
        # Build Binance multi-stream URL, e.g. btcusdt@depth@100ms/ethusdt@depth@100ms.
        streams = "/".join(f"{symbol.lower()}@depth@{depth_speed}" for symbol in symbols)
        return f"{BINANCE_WS_BASE}?streams={streams}"

    async def stream(self, should_continue: Callable[[], bool]) -> AsyncIterator[str]:
        # Main loop: reconnect on any websocket/network error.
        while should_continue():
            try:
                logger.info("Connecting WS: %s", self.ws_url)
                async with websockets.connect(self.ws_url, ping_interval=20, ping_timeout=20) as ws:
                    logger.info("WS connected")
                    async for raw in ws:
                        if not should_continue():
                            break
                        yield raw
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Websocket disconnected, reconnecting in %.1fs", self.reconnect_delay_sec)
                await asyncio.sleep(self.reconnect_delay_sec)


class KafkaDepthGateway:
    def __init__(self, bootstrap_servers: str, topic: str, mapper: DepthUpdateMapper) -> None:
        self.topic = topic
        self.mapper = mapper
        self.producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            # Use symbol as key to keep stable partitioning by market.
            key_serializer=lambda k: k.encode("utf-8"),
            # Serialize DTO as the existing raw_orderbook_diff JSON payload.
            value_serializer=lambda v: json.dumps(mapper.to_kafka_payload(v)).encode("utf-8"),
            # Wait for all replicas (single node in local setup) before ack.
            acks="all",
            # Small batching delay to reduce request overhead.
            linger_ms=10,
        )

    def publish(self, event: DepthUpdateDto) -> None:
        if not event.symbol:
            raise ValueError("symbol is required for Kafka key")
        # Non-blocking send; Kafka client handles batching in background.
        self.producer.send(self.topic, key=event.symbol, value=event)

    def flush(self) -> None:
        self.producer.flush()

    def close(self) -> None:
        self.producer.close()
