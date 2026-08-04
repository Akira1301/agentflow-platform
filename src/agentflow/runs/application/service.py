import logging
from typing import Any
from uuid import UUID, uuid4

from agentflow.coordination.errors import CoordinationUnavailableError
from agentflow.coordination.ports import RunCoordinationStore
from agentflow.messaging.outbox_events import run_requested_event, run_status_event
from agentflow.runs.domain.entities import Run, RunStep
from agentflow.runs.domain.errors import (
    RunAgentNotActiveError,
    RunAgentNotFoundError,
    RunNotFoundError,
    RunVersionConflictError,
)
from agentflow.runs.domain.repository import RunUnitOfWork
from agentflow.runs.events import RunStreamEvent, RunStreamEventType

logger = logging.getLogger(__name__)


class RunService:
    def __init__(
        self,
        unit_of_work: RunUnitOfWork,
        *,
        correlation_id: UUID | None = None,
        coordination: RunCoordinationStore | None = None,
        cancellation_ttl_seconds: int = 86400,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._correlation_id = correlation_id or uuid4()
        self._coordination = coordination
        self._cancellation_ttl_seconds = cancellation_ttl_seconds

    async def create(self, *, agent_id: UUID, input: dict[str, Any]) -> Run:
        async with self._unit_of_work as unit_of_work:
            configuration = await unit_of_work.agent_configurations.get(agent_id)
            if configuration is None:
                raise RunAgentNotFoundError(agent_id)
            if not configuration.is_active:
                raise RunAgentNotActiveError(agent_id)

            run = Run.create(
                agent_id=agent_id,
                input=input,
                max_steps=configuration.max_steps,
            )
            await unit_of_work.runs.add(run)
            await unit_of_work.outbox.add(
                run_requested_event(run, correlation_id=self._correlation_id)
            )
            await unit_of_work.commit()
        return run

    async def _signal_cancellation(self, run_id: UUID) -> None:
        if self._coordination is None:
            return
        try:
            await self._coordination.request_cancellation(
                run_id, ttl_seconds=self._cancellation_ttl_seconds
            )
        except CoordinationUnavailableError:
            logger.warning(
                "Redis cancellation signal was unavailable; "
                "PostgreSQL status is authoritative",
                extra={"run_id": str(run_id)},
            )

    async def get(self, run_id: UUID) -> Run:
        async with self._unit_of_work as unit_of_work:
            return await self._get_or_raise(unit_of_work, run_id)

    async def get_steps(self, run_id: UUID) -> tuple[RunStep, ...]:
        async with self._unit_of_work as unit_of_work:
            await self._get_or_raise(unit_of_work, run_id)
            steps = await unit_of_work.steps.list_for_run(run_id)
        return tuple(steps)

    async def cancel(self, run_id: UUID, *, expected_version: int) -> Run:
        async with self._unit_of_work as unit_of_work:
            run = await self._get_or_raise(unit_of_work, run_id)
            if run.version != expected_version:
                raise RunVersionConflictError
            run.cancel()
            await unit_of_work.runs.update(run, expected_version=expected_version)
            await unit_of_work.outbox.add(
                run_status_event(
                    run,
                    correlation_id=self._correlation_id,
                    causation_id=None,
                )
            )
            await unit_of_work.events.add(
                RunStreamEvent.create(
                    run_id=run.id,
                    event_type=RunStreamEventType.RUN_CANCELLED,
                    payload={"status": run.status.value},
                )
            )
            await unit_of_work.commit()
        await self._signal_cancellation(run_id)
        return run

    @staticmethod
    async def _get_or_raise(unit_of_work: RunUnitOfWork, run_id: UUID) -> Run:
        run = await unit_of_work.runs.get(run_id)
        if run is None:
            raise RunNotFoundError(run_id)
        return run
