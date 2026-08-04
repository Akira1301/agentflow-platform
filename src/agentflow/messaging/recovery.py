import logging
from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from sqlalchemy import func, select

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.messaging.contracts import RUN_REQUESTED
from agentflow.messaging.models import OutboxEventModel
from agentflow.messaging.outbox_events import run_requested_event
from agentflow.messaging.outbox_repository import SqlAlchemyOutboxRepository
from agentflow.runs.domain.entities import RunStatus
from agentflow.runs.infrastructure.models import RunModel, RunStepModel
from agentflow.runs.infrastructure.repositories import SqlAlchemyRunRepository

logger = logging.getLogger(__name__)


class StuckRunRecoveryService:
    def __init__(
        self,
        session_factory: SessionFactory,
        *,
        threshold_seconds: float,
        batch_size: int,
    ) -> None:
        self._session_factory = session_factory
        self._threshold_seconds = threshold_seconds
        self._batch_size = batch_size

    async def recover(self) -> tuple[UUID, ...]:
        now = datetime.now(UTC)
        stale_before = now - timedelta(seconds=self._threshold_seconds)
        last_step = (
            select(
                RunStepModel.run_id.label("run_id"),
                func.max(
                    func.coalesce(
                        RunStepModel.finished_at,
                        RunStepModel.started_at,
                    )
                ).label("last_activity"),
            )
            .group_by(RunStepModel.run_id)
            .subquery()
        )
        recent_recovery = (
            select(OutboxEventModel.id)
            .where(
                OutboxEventModel.aggregate_id == RunModel.id,
                OutboxEventModel.event_type == RUN_REQUESTED,
                OutboxEventModel.created_at > stale_before,
            )
            .exists()
        )
        async with self._session_factory() as session, session.begin():
            models = tuple(
                await session.scalars(
                    select(RunModel)
                    .outerjoin(last_step, last_step.c.run_id == RunModel.id)
                    .where(
                        RunModel.status == RunStatus.RUNNING,
                        func.coalesce(last_step.c.last_activity, RunModel.started_at)
                        <= stale_before,
                        ~recent_recovery,
                    )
                    .order_by(RunModel.started_at, RunModel.id)
                    .limit(self._batch_size)
                    .with_for_update(skip_locked=True, of=RunModel)
                )
            )
            outbox = SqlAlchemyOutboxRepository(session)
            recovered: list[UUID] = []
            for model in models:
                run = SqlAlchemyRunRepository._to_entity(model)
                await outbox.add(run_requested_event(run, correlation_id=uuid4()))
                recovered.append(run.id)
        if recovered:
            logger.warning(
                "Stuck Runs were scheduled for recovery",
                extra={"run_count": len(recovered)},
            )
        return tuple(recovered)
