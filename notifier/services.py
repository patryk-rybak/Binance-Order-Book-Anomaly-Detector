import logging
from typing import Any

from interfaces import TelegramGateway
from mappers import AlertDtoMapper, TelegramMessageMapper

logger = logging.getLogger("telegram-notifier")


class NotifyAlertService:
    # Service Layer use case: parse one alert, format it, and send it.
    def __init__(
            self,
            alert_mapper: AlertDtoMapper,
            message_mapper: TelegramMessageMapper,
            telegram_gateway: TelegramGateway,
    ) -> None:
        self.alert_mapper = alert_mapper
        self.message_mapper = message_mapper
        self.telegram_gateway = telegram_gateway

    def notify(self, raw_value: Any) -> bool:
        alert = self.alert_mapper.from_kafka_value(raw_value)
        telegram_message = self.message_mapper.format(alert)
        sent = self.telegram_gateway.send(telegram_message)
        if sent:
            logger.info("Alert sent to Telegram for symbol=%s", alert.symbol)
        return sent
