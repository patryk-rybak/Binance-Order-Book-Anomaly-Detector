from dataclasses import dataclass
from typing import List, Optional


@dataclass(frozen=True)
class DepthUpdateDto:
    event_type: Optional[str]
    event_time: Optional[int]
    symbol: Optional[str]
    first_update_id: Optional[int]
    final_update_id: Optional[int]
    bids: List[List[str]]
    asks: List[List[str]]
    ingest_ts: int
    source: str
