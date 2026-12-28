import time
from typing import Any, Dict, Optional

from dtos import DepthUpdateDto


class DepthUpdateMapper:
    # Normalize a Binance diffDepth frame into the Kafka DTO contract.
    def from_binance_payload(self, payload: Dict[str, Any]) -> Optional[DepthUpdateDto]:
        data = payload.get("data", {})
        event = DepthUpdateDto(
            event_type=data.get("e"),
            event_time=data.get("E"),
            symbol=data.get("s"),
            first_update_id=data.get("U"),
            final_update_id=data.get("u"),
            bids=data.get("b", []) or [],
            asks=data.get("a", []) or [],
            ingest_ts=int(time.time() * 1000),
            source="binance-ws",
        )
        if not self.is_valid(event):
            return None
        return event

    @staticmethod
    def is_valid(event: DepthUpdateDto) -> bool:
        # Basic guard: keep only meaningful depth updates.
        if not event.symbol or not event.event_time:
            return False
        if len(event.bids) == 0 and len(event.asks) == 0:
            return False
        return True

    @staticmethod
    def to_kafka_payload(event: DepthUpdateDto) -> Dict[str, Any]:
        # Preserve the exact raw_orderbook_diff JSON field names.
        return {
            "eventType": event.event_type,
            "eventTime": event.event_time,
            "symbol": event.symbol,
            "firstUpdateId": event.first_update_id,
            "finalUpdateId": event.final_update_id,
            "bids": event.bids,
            "asks": event.asks,
            "ingestTs": event.ingest_ts,
            "source": event.source,
        }
