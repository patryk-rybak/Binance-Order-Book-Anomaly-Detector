import logging

import requests

from interfaces import TelegramGateway

logger = logging.getLogger("telegram-notifier")


class HttpTelegramGateway(TelegramGateway):
    def __init__(self, token: str, chat_id: str, timeout_sec: float) -> None:
        self.chat_id = chat_id
        self.timeout_sec = timeout_sec
        self.url = f"https://api.telegram.org/bot{token}/sendMessage"

    def send(self, message: str) -> bool:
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


class NullTelegramGateway(TelegramGateway):
    # Special case for disabled Telegram delivery or placeholder credentials.
    def send(self, message: str) -> bool:
        logger.warning("Telegram disabled: set TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID")
        logger.info("Alert payload: %s", message)
        return False


def build_telegram_gateway(
        enabled: bool,
        token: str,
        chat_id: str,
        timeout_sec: float,
) -> TelegramGateway:
    if not enabled or token == "CHANGE_ME" or chat_id == "CHANGE_ME":
        return NullTelegramGateway()
    return HttpTelegramGateway(token, chat_id, timeout_sec)
