from uuid import UUID

from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.infrastructure.event_models import RunStreamEventModel
from agentflow.runs.infrastructure.models import RunModel


class SqlAlchemyRunStreamEventRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: RunStreamEvent) -> None:
        self._session.add(
            RunStreamEventModel(
                run_id=event.run_id,
                event_type=event.event_type.value,
                payload=event.payload,
                created_at=event.created_at,
            )
        )
        await self._session.flush()


class SqlAlchemyRunStreamEventStore:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def run_exists(self, run_id: UUID) -> bool:
        async with self._session_factory() as session:
            return bool(
                await session.scalar(select(exists().where(RunModel.id == run_id)))
            )

    async def list_after(
        self, run_id: UUID, *, after_id: int, limit: int
    ) -> tuple[RunStreamEvent, ...]:
        async with self._session_factory() as session:
            models = (
                await session.scalars(
                    select(RunStreamEventModel)
                    .where(
                        RunStreamEventModel.run_id == run_id,
                        RunStreamEventModel.id > after_id,
                    )
                    .order_by(RunStreamEventModel.id)
                    .limit(limit)
                )
            ).all()
        return tuple(
            RunStreamEvent(
                id=model.id,
                run_id=model.run_id,
                event_type=RunStreamEventType(model.event_type),
                payload=model.payload,
                created_at=model.created_at,
            )
            for model in models
        )
