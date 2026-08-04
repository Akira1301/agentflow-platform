from datetime import UTC, datetime, timedelta

from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.messaging.errors import OutboxClaimLostError
from agentflow.messaging.models import OutboxEventModel
from agentflow.messaging.outbox import OutboxEvent, OutboxStatus


class SqlAlchemyOutboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, event: OutboxEvent) -> None:
        self._session.add(_to_model(event))
        await self._session.flush()


class SqlAlchemyOutboxStore:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def pending_count(self) -> int:
        async with self._session_factory() as session:
            count = await session.scalar(
                select(func.count())
                .select_from(OutboxEventModel)
                .where(OutboxEventModel.status == OutboxStatus.PENDING)
            )
        return count or 0

    async def claim_batch(
        self, *, batch_size: int, lock_timeout_seconds: float
    ) -> tuple[OutboxEvent, ...]:
        now = datetime.now(UTC)
        stale_before = now - timedelta(seconds=lock_timeout_seconds)
        async with self._session_factory() as session, session.begin():
            result = await session.scalars(
                select(OutboxEventModel)
                .where(
                    or_(
                        and_(
                            OutboxEventModel.status == OutboxStatus.PENDING,
                            OutboxEventModel.available_at <= now,
                        ),
                        and_(
                            OutboxEventModel.status == OutboxStatus.PROCESSING,
                            OutboxEventModel.locked_at <= stale_before,
                        ),
                    )
                )
                .order_by(OutboxEventModel.created_at, OutboxEventModel.id)
                .limit(batch_size)
                .with_for_update(skip_locked=True)
            )
            models = tuple(result)
            for model in models:
                model.status = OutboxStatus.PROCESSING
                model.locked_at = now
            await session.flush()
            events = tuple(_to_entity(model) for model in models)
        return events

    async def mark_published(self, event: OutboxEvent) -> None:
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            result = await session.execute(
                update(OutboxEventModel)
                .where(
                    OutboxEventModel.id == event.id,
                    OutboxEventModel.status == OutboxStatus.PROCESSING,
                    OutboxEventModel.locked_at == event.locked_at,
                )
                .values(
                    status=OutboxStatus.PUBLISHED,
                    published_at=now,
                    locked_at=None,
                    last_error=None,
                )
            )
            if result.rowcount != 1:
                raise OutboxClaimLostError(f"Outbox claim {event.id} was lost")

    async def refresh_claim(self, event: OutboxEvent) -> OutboxEvent:
        now = datetime.now(UTC)
        async with self._session_factory() as session, session.begin():
            result = await session.execute(
                update(OutboxEventModel)
                .where(
                    OutboxEventModel.id == event.id,
                    OutboxEventModel.status == OutboxStatus.PROCESSING,
                    OutboxEventModel.locked_at == event.locked_at,
                )
                .values(locked_at=now)
            )
            if result.rowcount != 1:
                raise OutboxClaimLostError(f"Outbox claim {event.id} was lost")
        event.locked_at = now
        return event

    async def schedule_retry(
        self,
        event: OutboxEvent,
        *,
        error: str,
        base_delay_seconds: float,
        max_delay_seconds: float,
    ) -> None:
        now = datetime.now(UTC)
        retry_count = event.retry_count + 1
        delay = min(base_delay_seconds * (2 ** (retry_count - 1)), max_delay_seconds)
        async with self._session_factory() as session, session.begin():
            result = await session.execute(
                update(OutboxEventModel)
                .where(
                    OutboxEventModel.id == event.id,
                    OutboxEventModel.status == OutboxStatus.PROCESSING,
                    OutboxEventModel.locked_at == event.locked_at,
                )
                .values(
                    status=OutboxStatus.PENDING,
                    retry_count=retry_count,
                    last_error=error[:4000],
                    available_at=now + timedelta(seconds=delay),
                    locked_at=None,
                )
            )
            if result.rowcount != 1:
                raise OutboxClaimLostError(f"Outbox claim {event.id} was lost")

    async def mark_failed(self, event: OutboxEvent, *, error: str) -> None:
        async with self._session_factory() as session, session.begin():
            result = await session.execute(
                update(OutboxEventModel)
                .where(
                    OutboxEventModel.id == event.id,
                    OutboxEventModel.status == OutboxStatus.PROCESSING,
                    OutboxEventModel.locked_at == event.locked_at,
                )
                .values(
                    status=OutboxStatus.FAILED,
                    locked_at=None,
                    last_error=error[:4000],
                )
            )
            if result.rowcount != 1:
                raise OutboxClaimLostError(f"Outbox claim {event.id} was lost")


def _to_model(event: OutboxEvent) -> OutboxEventModel:
    return OutboxEventModel(
        id=event.id,
        aggregate_type=event.aggregate_type,
        aggregate_id=event.aggregate_id,
        event_type=event.event_type,
        payload=event.payload,
        correlation_id=event.correlation_id,
        causation_id=event.causation_id,
        schema_version=event.schema_version,
        status=event.status,
        created_at=event.created_at,
        published_at=event.published_at,
        retry_count=event.retry_count,
        last_error=event.last_error,
        available_at=event.available_at,
        locked_at=event.locked_at,
    )


def _to_entity(model: OutboxEventModel) -> OutboxEvent:
    return OutboxEvent(
        id=model.id,
        aggregate_type=model.aggregate_type,
        aggregate_id=model.aggregate_id,
        event_type=model.event_type,
        payload=model.payload,
        correlation_id=model.correlation_id,
        causation_id=model.causation_id,
        schema_version=model.schema_version,
        status=model.status,
        created_at=model.created_at,
        published_at=model.published_at,
        retry_count=model.retry_count,
        last_error=model.last_error,
        available_at=model.available_at,
        locked_at=model.locked_at,
    )
