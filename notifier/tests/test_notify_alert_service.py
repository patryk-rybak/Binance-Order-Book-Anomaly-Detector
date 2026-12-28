import json
import unittest

from mappers import AlertDtoMapper, TelegramMessageMapper
from services import NotifyAlertService
from tests.stubs import StubTelegramGateway


class TestNotifyAlertService(unittest.TestCase):

    def test_notify_formats_and_sends_alert(self) -> None:
        payload = {
            "id": "123e4567-e89b-12d3-a456-426614174000",
            "symbol": "BTCUSDT",
            "windowStart": "2026-01-01T00:00:00Z",
            "windowEnd": "2026-01-01T00:00:05Z",
            "totalAskVolume": 150.0,
            "notionalUsdt": 150.0,
            "threshold": 100.0,
            "suspiciousSide": "ASK",
            "score": 1.5,
            "description": "High ask volume on BTCUSDT in 5s window",
            "createdAt": "2026-01-01T00:00:05Z",
        }
        raw_message = json.dumps(payload).encode("utf-8")

        gateway = StubTelegramGateway()
        service = NotifyAlertService(
            AlertDtoMapper(),
            TelegramMessageMapper(),
            gateway,
        )

        sent = service.notify(raw_message)

        self.assertTrue(sent)
        self.assertEqual(
            gateway.messages,
            [
                "[ALERT] Binance order book anomaly\n"
                "Symbol: BTCUSDT\n"
                "Ask volume: 150.0\n"
                "Threshold: 100.0\n"
                "Window: 2026-01-01T00:00:00Z -> 2026-01-01T00:00:05Z\n"
                "Description: High ask volume on BTCUSDT in 5s window"
            ],
        )


if __name__ == "__main__":
    unittest.main()
