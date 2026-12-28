import logging
from typing import Any, Dict

import psycopg

logger = logging.getLogger("alert-db-writer")


INSERT_SQL = """
-- Idempotent insert: repeated alert ids are ignored.
INSERT INTO market_alerts (
    id,
    symbol,
    window_start,
    window_end,
    score,
    suspicious_side,
    notional_usdt,
    description,
    created_at
) VALUES (
    %(id)s,
    %(symbol)s,
    %(window_start)s,
    %(window_end)s,
    %(score)s,
    %(suspicious_side)s,
    %(notional_usdt)s,
    %(description)s,
    %(created_at)s
)
ON CONFLICT (id) DO NOTHING
"""


class MarketAlertTableGateway:
    # Table Data Gateway for all market_alerts table access.
    def __init__(self, conn: psycopg.Connection) -> None:
        self.conn = conn

    def insert(self, params: Dict[str, Any]) -> None:
        try:
            with self.conn.cursor() as cur:
                cur.execute(INSERT_SQL, params)
            self.conn.commit()
        except Exception:
            try:
                self.conn.rollback()
            except Exception:
                logger.exception("Failed to rollback transaction")
            raise
