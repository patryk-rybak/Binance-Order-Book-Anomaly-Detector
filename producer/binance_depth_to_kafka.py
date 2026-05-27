import asyncio
import json
import logging
import os
import signal
import sys
import time
from typing import Any, Dict, List

from kafka import KafkaProducer
import websockets


# Streams Binance diffDepth events and forwards normalized JSON to Kafka.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("binance-depth-producer")


BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"


def env_list(name: str, default: str) -> List[str]:
    # Parse comma-separated env values into a cleaned list.
    raw = os.getenv(name, default)
    return [x.strip() for x in raw.split(",") if x.strip()]


def build_stream_url(symbols: List[str], depth_speed: str) -> str:
    # Build Binance multi-stream URL, e.g. btcusdt@depth@100ms/ethusdt@depth@100ms.
    streams = "/".join(f"{symbol.lower()}@depth@{depth_speed}" for symbol in symbols)
    return f"{BINANCE_WS_BASE}?streams={streams}"


def now_ms() -> int:
    # Producer-side ingest timestamp (epoch milliseconds).
    return int(time.time() * 1000)


def normalize_event(payload: Dict[str, Any]) -> Dict[str, Any]:
    # Keep only fields used by downstream Flink processing.
    data = payload.get("data", {})
    event = {
        "eventType": data.get("e"),
        "eventTime": data.get("E"),
        "symbol": data.get("s"),
        "firstUpdateId": data.get("U"),
        "finalUpdateId": data.get("u"),
        "bids": data.get("b", []),
        "asks": data.get("a", []),
        "ingestTs": now_ms(),
        "source": "binance-ws",
    }
    return event


def is_valid_event(event: Dict[str, Any]) -> bool:
    # Basic guard: keep only meaningful depth updates.
    if not event.get("symbol") or not event.get("eventTime"):
        return False
    bids = event.get("bids") or []
    asks = event.get("asks") or []
    if len(bids) == 0 and len(asks) == 0:
        return False
    return True


class App:
    def __init__(self) -> None:
        self.running = True
        # Kafka and Binance settings are configurable through environment variables.
        self.kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "raw_orderbook_diff")
        self.symbols = env_list("SYMBOLS", "btcusdt,ethusdt")
        self.depth_speed = os.getenv("DEPTH_SPEED", "100ms")
        self.reconnect_delay_sec = float(os.getenv("RECONNECT_DELAY_SEC", "3"))

        self.producer = KafkaProducer(
            bootstrap_servers=self.kafka_bootstrap,
            # Use symbol as key to keep stable partitioning by market.
            key_serializer=lambda k: k.encode("utf-8"),
            # Serialize Python dict as UTF-8 JSON payload.
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            # Wait for all replicas (single node in local setup) before ack.
            acks="all",
            # Small batching delay to reduce request overhead.
            linger_ms=10,
        )

    def stop(self) -> None:
        logger.info("Stopping producer...")
        self.running = False

    async def run(self) -> None:
        ws_url = build_stream_url(self.symbols, self.depth_speed)
        logger.info("Starting Binance depth producer")
        logger.info("Symbols: %s | Topic: %s | Kafka: %s", self.symbols, self.kafka_topic, self.kafka_bootstrap)

        # Main loop: reconnect on any websocket/network error.
        while self.running:
            try:
                logger.info("Connecting WS: %s", ws_url)
                async with websockets.connect(ws_url, ping_interval=20, ping_timeout=20) as ws:
                    logger.info("WS connected")
                    async for raw in ws:
                        if not self.running:
                            break
                        try:
                            payload = json.loads(raw)
                            event = normalize_event(payload)
                            if not is_valid_event(event):
                                continue

                            key = event["symbol"]
                            # Non-blocking send; Kafka client handles batching in background.
                            self.producer.send(self.kafka_topic, key=key, value=event)
                        except json.JSONDecodeError:
                            logger.warning("Invalid JSON from websocket, skipping")
                        except Exception:
                            logger.exception("Failed to process message, skipping")
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Websocket disconnected, reconnecting in %.1fs", self.reconnect_delay_sec)
                await asyncio.sleep(self.reconnect_delay_sec)

        # Flush in-flight records before shutdown.
        self.producer.flush()
        self.producer.close()
        logger.info("Producer stopped")


async def main() -> None:
    app = App()
    loop = asyncio.get_running_loop()

    def _shutdown(*_: Any) -> None:
        app.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _shutdown)
        except NotImplementedError:
            pass

    await app.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
