from abc import ABC, abstractmethod


class TelegramGateway(ABC):
    # Separated interface for sending a formatted message to Telegram.
    @abstractmethod
    def send(self, message: str) -> bool:
        raise NotImplementedError
