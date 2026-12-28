from typing import List

from interfaces import TelegramGateway


class StubTelegramGateway(TelegramGateway):
    # Test service stub: records messages and reports successful delivery.
    def __init__(self) -> None:
        self.messages: List[str] = []

    def send(self, message: str) -> bool:
        self.messages.append(message)
        return True
