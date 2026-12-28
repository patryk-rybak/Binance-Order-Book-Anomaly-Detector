import logging
import os
import signal
import sys
import time
from typing import Any, Optional

from kafka import KafkaConsumer
import psycopg  # type: ignore[import-not-found]

from mappers import AlertDtoMapper, AlertRowMapper
from services import PersistAlertService
from table_gateway import MarketAlertTableGateway


# Consumes Kafka alerts and persists them in PostgreSQL.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("alert-db-writer")


def env_or_default(name: str, default: str) -> str:
    # Read env var with fallback and trimmed value.
    value = os.getenv(name, default).strip()
    return value if value else default


class App:
    def __init__(self) -> None:
        self.running = True
        # Retry delay used after fatal loop errors.
        self.retry_delay_sec = float(env_or_default("RETRY_DELAY_SEC", "3"))

        # Kafka consumer configuration.
        self.kafka_bootstrap = env_or_default("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        self.kafka_topic = env_or_default("KAFKA_ALERT_TOPIC", "anomaly_alerts")
        self.kafka_group_id = env_or_default("KAFKA_GROUP_ID", "alert-db-writer-group")

        # PostgreSQL connection settings.
        self.postgres_host = env_or_default("POSTGRES_HOST", "localhost")
        self.postgres_port = int(env_or_default("POSTGRES_PORT", "5432"))
        self.postgres_db = env_or_default("POSTGRES_DB", "market_monitor")
        self.postgres_user = env_or_default("POSTGRES_USER", "app")
        self.postgres_password = env_or_default("POSTGRES_PASSWORD", "app")

        self.consumer: Optional[KafkaConsumer] = None
        self.conn: Optional[psycopg.Connection] = None

    def stop(self) -> None:
        logger.info("Stopping DB writer...")
        self.running = False

    def _connect_consumer(self) -> KafkaConsumer:
        # Create Kafka consumer subscribed to alert topic.
        logger.info(
            "Connecting Kafka consumer bootstrap=%s topic=%s group=%s",
            self.kafka_bootstrap,
            self.kafka_topic,
            self.kafka_group_id,
        )
        return KafkaConsumer(
            self.kafka_topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id=self.kafka_group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda v: v,
        )

    def _connect_postgres(self) -> psycopg.Connection:
        # Open PostgreSQL connection with manual commit mode.
        logger.info(
            "Connecting PostgreSQL host=%s port=%s db=%s user=%s",
            self.postgres_host,
            self.postgres_port,
            self.postgres_db,
            self.postgres_user,
        )
        return psycopg.connect(
            host=self.postgres_host,
            port=self.postgres_port,
            dbname=self.postgres_db,
            user=self.postgres_user,
            password=self.postgres_password,
            autocommit=False,
        )

    def run(self) -> None:
        # Main loop: reconnect on Kafka or PostgreSQL failures.
        while self.running:
            try:
                self.conn = self._connect_postgres()
                table_gateway = MarketAlertTableGateway(self.conn)
                persist_service = PersistAlertService(
                    AlertDtoMapper(),
                    AlertRowMapper(),
                    table_gateway,
                )
                self.consumer = self._connect_consumer()
                logger.info("DB writer is running")

                for message in self.consumer:
                    if not self.running:
                        break

                    try:
                        persist_service.persist(message.value)
                    except Exception:
                        logger.exception("Failed to persist Kafka alert")
            except Exception:
                if not self.running:
                    break
                logger.exception("DB writer error, reconnecting in %.1fs", self.retry_delay_sec)
                time.sleep(self.retry_delay_sec)
            finally:
                if self.consumer is not None:
                    try:
                        self.consumer.close()
                    except Exception:
                        logger.exception("Failed to close Kafka consumer")
                    self.consumer = None

                if self.conn is not None:
                    try:
                        self.conn.close()
                    except Exception:
                        logger.exception("Failed to close PostgreSQL connection")
                    self.conn = None

        logger.info("DB writer stopped")


def main() -> None:
    app = App()

    def _shutdown(*_: Any) -> None:
        app.stop()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            signal.signal(sig, _shutdown)
        except Exception:
            pass

    app.run()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit(0)
