import json
import math
from datetime import datetime, timezone
from typing import Any, Dict

from dtos import AlertDto


class AlertDtoMapper:
    # Convert a raw Kafka message into the shared alert DTO contract.
    def from_kafka_value(self, raw: Any) -> AlertDto:
        if isinstance(raw, (bytes, bytearray)):
            raw = raw.decode("utf-8")
        if not isinstance(raw, str):
            raise ValueError("Unsupported message type")

        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError("Alert payload must be a JSON object")

        return AlertDto(
            id=self._text(payload, "id"),
            symbol=self._text(payload, "symbol"),
            window_start=self._text(payload, "windowStart"),
            window_end=self._text(payload, "windowEnd"),
            total_ask_volume=self._number(payload, "totalAskVolume"),
            notional_usdt=self._number(payload, "notionalUsdt"),
            threshold=self._number(payload, "threshold"),
            suspicious_side=self._text_or_default(payload, "suspiciousSide", "ASK"),
            score=self._number(payload, "score"),
            description=self._text(payload, "description"),
            created_at=self._text(payload, "createdAt"),
        )

    @staticmethod
    def _text(payload: Dict[str, Any], key: str) -> str:
        value = payload.get(key)
        if not isinstance(value, str):
            raise ValueError(f"Alert field '{key}' must be a string")
        return value

    @staticmethod
    def _text_or_default(payload: Dict[str, Any], key: str, default: str) -> str:
        value = payload.get(key, default)
        if not isinstance(value, str):
            raise ValueError(f"Alert field '{key}' must be a string")
        return value

    @staticmethod
    def _number(payload: Dict[str, Any], key: str) -> float:
        value = payload.get(key)
        if isinstance(value, bool):
            raise ValueError(f"Alert field '{key}' must be a number")
        try:
            number = float(value)
        except (TypeError, ValueError) as exc:
            raise ValueError(f"Alert field '{key}' must be a number") from exc
        if not math.isfinite(number):
            raise ValueError(f"Alert field '{key}' must be finite")
        return number


def parse_iso_datetime(value: str) -> datetime:
    # Parse ISO timestamp and normalize UTC suffix when needed.
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=timezone.utc)
    return parsed


class AlertRowMapper:
    # Convert an alert DTO into market_alerts insert parameters.
    def to_insert_params(self, alert: AlertDto) -> Dict[str, Any]:
        return {
            "id": alert.id,
            "symbol": alert.symbol,
            "window_start": parse_iso_datetime(alert.window_start),
            "window_end": parse_iso_datetime(alert.window_end),
            "score": float(alert.score),
            "suspicious_side": alert.suspicious_side,
            "notional_usdt": float(alert.notional_usdt),
            "description": alert.description,
            "created_at": parse_iso_datetime(alert.created_at),
        }
