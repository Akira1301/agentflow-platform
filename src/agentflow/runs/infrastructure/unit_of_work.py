from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.messaging.outbox_repository import SqlAlchemyOutboxRepository
from agentflow.runs.infrastructure.event_repository import (
    SqlAlchemyRunStreamEventRepository,
)
from agentflow.runs.infrastructure.repositories import (
    SqlAlchemyAgentRunConfigurationRepository,
    SqlAlchemyRunRepository,
    SqlAlchemyRunStepRepository,
)


class SqlAlchemyRunUnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.agent_configurations = SqlAlchemyAgentRunConfigurationRepository(session)
        self.runs = SqlAlchemyRunRepository(session)
        self.steps = SqlAlchemyRunStepRepository(session)
        self.outbox = SqlAlchemyOutboxRepository(session)
        self.events = SqlAlchemyRunStreamEventRepository(session)

    async def __aenter__(self) -> Self:
        await self._session.begin()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._session.in_transaction():
            await self._session.rollback()

    async def commit(self) -> None:
        await self._session.commit()
