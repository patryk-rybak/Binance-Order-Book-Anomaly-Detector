import json
from typing import Optional

from dtos import DepthUpdateDto
from gateways import KafkaDepthGateway
from mappers import DepthUpdateMapper


class DepthIngestService:
    # Application use case: parse one raw frame, normalize it, publish it.
    def __init__(self, mapper: DepthUpdateMapper, publisher: KafkaDepthGateway) -> None:
        self.mapper = mapper
        self.publisher = publisher

    def ingest(self, raw_message: str) -> Optional[DepthUpdateDto]:
        payload = json.loads(raw_message)
        event = self.mapper.from_binance_payload(payload)
        if event is None:
            return None
        self.publisher.publish(event)
        return event
