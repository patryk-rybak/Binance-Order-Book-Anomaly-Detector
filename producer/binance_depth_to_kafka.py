import asyncio
import json
import logging
import os
import signal
import sys
from typing import Any, List

from gateways import BinanceDepthGateway, KafkaDepthGateway
from mappers import DepthUpdateMapper
from services import DepthIngestService


# Streams Binance diffDepth events and forwards normalized JSON to Kafka.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("binance-depth-producer")


def env_list(name: str, default: str) -> List[str]:
    # Parse comma-separated env values into a cleaned list.
    raw = os.getenv(name, default)
    return [x.strip() for x in raw.split(",") if x.strip()]


class App:
    def __init__(self) -> None:
        self.running = True
        # Kafka and Binance settings are configurable through environment variables.
        self.kafka_bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        self.kafka_topic = os.getenv("KAFKA_TOPIC", "raw_orderbook_diff")
        self.symbols = env_list("SYMBOLS", "btcusdt,ethusdt")
        self.depth_speed = os.getenv("DEPTH_SPEED", "100ms")
        self.reconnect_delay_sec = float(os.getenv("RECONNECT_DELAY_SEC", "3"))

        self.mapper = DepthUpdateMapper()
        self.binance_gateway = BinanceDepthGateway(
            self.symbols,
            self.depth_speed,
            self.reconnect_delay_sec,
        )
        self.kafka_gateway = KafkaDepthGateway(
            self.kafka_bootstrap,
            self.kafka_topic,
            self.mapper,
        )
        self.ingest_service = DepthIngestService(self.mapper, self.kafka_gateway)

    def stop(self) -> None:
        logger.info("Stopping producer...")
        self.running = False

    async def run(self) -> None:
        logger.info("Starting Binance depth producer")
        logger.info("Symbols: %s | Topic: %s | Kafka: %s", self.symbols, self.kafka_topic, self.kafka_bootstrap)

        try:
            async for raw in self.binance_gateway.stream(lambda: self.running):
                try:
                    self.ingest_service.ingest(raw)
                except json.JSONDecodeError:
                    logger.warning("Invalid JSON from websocket, skipping")
                except Exception:
                    logger.exception("Failed to process message, skipping")
        finally:
            # Flush in-flight records before shutdown.
            self.kafka_gateway.flush()
            self.kafka_gateway.close()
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
