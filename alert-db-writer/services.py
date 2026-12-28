import logging
from typing import Any

from mappers import AlertDtoMapper, AlertRowMapper
from table_gateway import MarketAlertTableGateway

logger = logging.getLogger("alert-db-writer")


class PersistAlertService:
    # Service Layer use case: map one alert and insert it into PostgreSQL.
    def __init__(
            self,
            alert_mapper: AlertDtoMapper,
            row_mapper: AlertRowMapper,
            table_gateway: MarketAlertTableGateway,
    ) -> None:
        self.alert_mapper = alert_mapper
        self.row_mapper = row_mapper
        self.table_gateway = table_gateway

    def persist(self, raw_value: Any) -> None:
        alert = self.alert_mapper.from_kafka_value(raw_value)
        params = self.row_mapper.to_insert_params(alert)
        self.table_gateway.insert(params)
        logger.info(
            "Alert persisted id=%s symbol=%s score=%.4f",
            alert.id,
            alert.symbol,
            alert.score,
        )
