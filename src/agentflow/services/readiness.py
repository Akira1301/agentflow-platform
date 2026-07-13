import logging
from typing import Protocol

logger = logging.getLogger(__name__)


class DatabaseProbe(Protocol):
    async def is_available(self) -> bool: ...


class DatabaseReadinessService:
    def __init__(self, database: DatabaseProbe) -> None:
        self._database = database

    async def is_ready(self) -> bool:
        is_available = await self._database.is_available()
        if not is_available:
            logger.warning("Database readiness check failed")
        return is_available
