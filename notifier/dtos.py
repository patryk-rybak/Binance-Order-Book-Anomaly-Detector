from dataclasses import dataclass


@dataclass(frozen=True)
class AlertDto:
    id: str
    symbol: str
    window_start: str
    window_end: str
    total_ask_volume: float
    notional_usdt: float
    threshold: float
    suspicious_side: str
    score: float
    description: str
    created_at: str
