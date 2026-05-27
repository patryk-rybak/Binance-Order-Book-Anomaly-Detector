import json
import logging
import os
import signal
import sys
import time
from datetime import datetime, timezone
from typing import Any, Dict, Optional

from kafka import KafkaConsumer
import psycopg  # type: ignore[import-not-found]


# Consumes Kafka alerts and persists them in PostgreSQL.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("alert-db-writer")


INSERT_SQL = """
-- Idempotent insert: repeated alert ids are ignored.
INSERT INTO market_alerts (
    id,
    symbol,
    window_start,
    window_end,
    score,
    suspicious_side,
    notional_usdt,
    description,
    created_at
) VALUES (
    %(id)s,
    %(symbol)s,
    %(window_start)s,
    %(window_end)s,
    %(score)s,
    %(suspicious_side)s,
    %(notional_usdt)s,
    %(description)s,
    %(created_at)s
)
ON CONFLICT (id) DO NOTHING
"""


def env_or_default(name: str, default: str) -> str:
    # Read env var with fallback and trimmed value.
    value = os.getenv(name, default).strip()
    return value if value else default


def parse_iso_datetime(value: str) -> datetime:
    # Parse ISO timestamp and normalize UTC suffix when needed.
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


def parse_alert(raw: Any) -> Dict[str, Any]:
    # Convert raw Kafka message into a DB-ready dictionary.
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if not isinstance(raw, str):
        raise ValueError("Unsupported Kafka message type")

    alert = json.loads(raw)
    return {
        "id": alert["id"],
        "symbol": alert["symbol"],
        "window_start": parse_iso_datetime(alert["windowStart"]),
        "window_end": parse_iso_datetime(alert["windowEnd"]),
        "score": float(alert["score"]),
        "suspicious_side": alert.get("suspiciousSide", "ASK"),
        "notional_usdt": float(alert["notionalUsdt"]),
        "description": alert["description"],
        "created_at": parse_iso_datetime(alert["createdAt"]),
    }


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

    def _handle_message(self, raw: Any) -> None:
        if self.conn is None:
            raise RuntimeError("PostgreSQL connection is not initialized")

        # Parse alert and persist a single row.
        row = parse_alert(raw)
        with self.conn.cursor() as cur:
            cur.execute(INSERT_SQL, row)
        self.conn.commit()
        logger.info(
            "Alert persisted id=%s symbol=%s score=%.4f",
            row["id"],
            row["symbol"],
            row["score"],
        )

    def run(self) -> None:
        # Main loop: reconnect on Kafka or PostgreSQL failures.
        while self.running:
            try:
                self.conn = self._connect_postgres()
                self.consumer = self._connect_consumer()
                logger.info("DB writer is running")

                for message in self.consumer:
                    if not self.running:
                        break

                    try:
                        self._handle_message(message.value)
                    except Exception:
                        # Roll back failed transaction before processing next message.
                        if self.conn is not None:
                            try:
                                self.conn.rollback()
                            except Exception:
                                logger.exception("Failed to rollback transaction")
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
