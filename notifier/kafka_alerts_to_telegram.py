import json
import logging
import os
import signal
import sys
import time
from typing import Any, Dict, Optional

import requests
from kafka import KafkaConsumer


# Consumes Kafka alerts and sends them to Telegram Bot API.
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("telegram-notifier")


def env_or_default(name: str, default: str) -> str:
    # Read env var with a safe fallback and strip whitespace.
    value = os.getenv(name, default).strip()
    return value if value else default


def env_bool(name: str, default: bool) -> bool:
    # Parse common truthy string values from env.
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def parse_json(raw: Any) -> Dict[str, Any]:
    # Kafka client returns bytes, convert to JSON dict.
    if isinstance(raw, (bytes, bytearray)):
        raw = raw.decode("utf-8")
    if isinstance(raw, str):
        return json.loads(raw)
    raise ValueError("Unsupported message type")


def format_alert_message(alert: Dict[str, Any]) -> str:
    # Build human-readable Telegram message from alert payload.
    symbol = alert.get("symbol", "UNKNOWN")
    total = alert.get("totalAskVolume", "n/a")
    threshold = alert.get("threshold", "n/a")
    window_start = alert.get("windowStart", "n/a")
    window_end = alert.get("windowEnd", "n/a")
    description = alert.get("description", "No description")

    return (
        "[ALERT] Binance order book anomaly\n"
        f"Symbol: {symbol}\n"
        f"Ask volume: {total}\n"
        f"Threshold: {threshold}\n"
        f"Window: {window_start} -> {window_end}\n"
        f"Description: {description}"
    )


class TelegramClient:
    def __init__(self, token: str, chat_id: str, timeout_sec: float) -> None:
        # Keep safe no-op mode when token/chat id placeholders are used.
        self.enabled = token != "CHANGE_ME" and chat_id != "CHANGE_ME"
        self.chat_id = chat_id
        self.timeout_sec = timeout_sec
        self.url = f"https://api.telegram.org/bot{token}/sendMessage"

    def send(self, message: str) -> bool:
        if not self.enabled:
            logger.warning("Telegram disabled: set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID")
            logger.info("Alert payload: %s", message)
            return False

        # Telegram sendMessage endpoint.
        response = requests.post(
            self.url,
            json={
                "chat_id": self.chat_id,
                "text": message,
                "disable_web_page_preview": True,
            },
            timeout=self.timeout_sec,
        )

        if response.status_code >= 400:
            raise RuntimeError(f"Telegram API error {response.status_code}: {response.text}")

        return True


class App:
    def __init__(self) -> None:
        self.running = True
        # Runtime configuration from environment variables.
        self.kafka_bootstrap = env_or_default("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
        self.kafka_topic = env_or_default("KAFKA_ALERT_TOPIC", "anomaly_alerts")
        self.kafka_group_id = env_or_default("KAFKA_GROUP_ID", "telegram-notifier-group")
        self.retry_delay_sec = float(env_or_default("RETRY_DELAY_SEC", "3"))
        self.telegram_enabled = env_bool("TELEGRAM_ENABLED", True)

        token = env_or_default("TELEGRAM_BOT_TOKEN", "CHANGE_ME")
        chat_id = env_or_default("TELEGRAM_CHAT_ID", "CHANGE_ME")
        timeout_sec = float(env_or_default("TELEGRAM_HTTP_TIMEOUT_SEC", "10"))
        self.telegram = TelegramClient(token, chat_id, timeout_sec)

        self.consumer: Optional[KafkaConsumer] = None

    def stop(self) -> None:
        logger.info("Stopping notifier...")
        self.running = False

    def _connect_consumer(self) -> KafkaConsumer:
        # Create Kafka consumer for alert topic.
        logger.info(
            "Connecting Kafka consumer bootstrap=%s topic=%s group=%s",
            self.kafka_bootstrap,
            self.kafka_topic,
            self.kafka_group_id,
        )
        consumer = KafkaConsumer(
            self.kafka_topic,
            bootstrap_servers=self.kafka_bootstrap,
            group_id=self.kafka_group_id,
            auto_offset_reset="latest",
            enable_auto_commit=True,
            value_deserializer=lambda v: v,
        )
        return consumer

    def run(self) -> None:
        if not self.telegram_enabled:
            logger.warning("TELEGRAM_ENABLED=false, notifier will only log alerts")

        # Main loop: reconnect on transient Kafka/network failures.
        while self.running:
            try:
                self.consumer = self._connect_consumer()
                logger.info("Kafka consumer connected")

                for message in self.consumer:
                    if not self.running:
                        break

                    try:
                        alert = parse_json(message.value)
                        telegram_message = format_alert_message(alert)

                        if self.telegram_enabled:
                            sent = self.telegram.send(telegram_message)
                            if sent:
                                logger.info("Alert sent to Telegram for symbol=%s", alert.get("symbol", "UNKNOWN"))
                        else:
                            logger.info("Notifier log-only mode: %s", telegram_message)
                    except Exception:
                        logger.exception("Failed to process alert message")
            except Exception:
                if not self.running:
                    break
                logger.exception("Notifier error, reconnecting in %.1fs", self.retry_delay_sec)
                time.sleep(self.retry_delay_sec)
            finally:
                if self.consumer is not None:
                    try:
                        self.consumer.close()
                    except Exception:
                        logger.exception("Failed to close Kafka consumer")
                    self.consumer = None

        logger.info("Notifier stopped")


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
