from typing import Protocol
from uuid import UUID

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.runs.domain.entities import Run
from agentflow.runs.infrastructure.repositories import SqlAlchemyRunRepository


class RunLoader(Protocol):
    async def get(self, run_id: UUID) -> Run | None: ...


class SqlAlchemyRunLoader:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def get(self, run_id: UUID) -> Run | None:
        async with self._session_factory() as session:
            return await SqlAlchemyRunRepository(session).get(run_id)
