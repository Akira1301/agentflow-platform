from datetime import UTC, datetime
from typing import cast
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.agents.infrastructure.models import AgentModel
from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.messaging.outbox_events import (
    run_status_event,
    workflow_step_completed_event,
)
from agentflow.runs.domain.entities import Run, RunStatus, RunStep, RunStepStatus
from agentflow.runs.domain.errors import RunNotFoundError
from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.infrastructure.models import RunModel, RunStepModel
from agentflow.runs.infrastructure.repositories import (
    SqlAlchemyRunRepository,
    SqlAlchemyRunStepRepository,
)
from agentflow.runs.infrastructure.unit_of_work import SqlAlchemyRunUnitOfWork
from agentflow.workflows.errors import (
    WorkflowCancelledError,
    WorkflowMaxStepsExceededError,
    WorkflowStateError,
)
from agentflow.workflows.persistence import WorkflowRunContext


class SqlAlchemyWorkflowPersistence:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def load_run_context(self, run_id: UUID) -> WorkflowRunContext:
        async with self._session_factory() as session:
            row = (
                await session.execute(
                    select(
                        RunModel.id,
                        RunModel.input,
                        RunModel.current_step,
                        RunModel.max_steps,
                        RunModel.status,
                        RunModel.started_at,
                        AgentModel.id.label("agent_id"),
                        AgentModel.system_prompt,
                        AgentModel.model,
                        AgentModel.temperature,
                        AgentModel.timeout_seconds,
                        AgentModel.tool_names,
                    )
                    .join(AgentModel, AgentModel.id == RunModel.agent_id)
                    .where(RunModel.id == run_id)
                )
            ).one_or_none()
        if row is None:
            raise RunNotFoundError(run_id)
        if row.status not in {RunStatus.QUEUED, RunStatus.RUNNING}:
            raise WorkflowStateError(
                f"Run {run_id} must be queued or running before workflow execution"
            )
        return WorkflowRunContext(
            run_id=row.id,
            agent_id=row.agent_id,
            user_input=cast(dict[str, object], row.input),
            system_prompt=row.system_prompt,
            model=row.model,
            temperature=row.temperature,
            current_step=row.current_step,
            max_steps=row.max_steps,
            timeout_seconds=row.timeout_seconds,
            status=row.status,
            tool_names=tuple(row.tool_names),
            started_at=row.started_at,
        )

    async def load_steps(self, run_id: UUID) -> tuple[RunStep, ...]:
        async with self._session_factory() as session:
            steps = await SqlAlchemyRunStepRepository(session).list_for_run(run_id)
        return tuple(steps)

    async def is_cancelled(self, run_id: UUID) -> bool:
        async with self._session_factory() as session:
            status = await session.scalar(
                select(RunModel.status).where(RunModel.id == run_id)
            )
        return status is RunStatus.CANCELLED

    async def mark_running(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                expected_version = run.version
                run.start()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    run_status_event(
                        run,
                        correlation_id=correlation_id,
                        causation_id=causation_id,
                    )
                )
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.RUN_STARTED,
                        payload={
                            "status": run.status.value,
                            "current_step": run.current_step,
                        },
                    )
                )
                await unit_of_work.commit()

    async def start_step(
        self, *, run_id: UUID, node_name: str, input: dict[str, object]
    ) -> RunStep:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                if run.status is not RunStatus.RUNNING:
                    raise WorkflowStateError("Run must be running to start a step")
                if run.current_step >= run.max_steps:
                    raise WorkflowMaxStepsExceededError("Run reached max_steps")
                sequence_number = run.current_step + 1
                existing_model = await session.scalar(
                    select(RunStepModel)
                    .where(
                        RunStepModel.run_id == run_id,
                        RunStepModel.sequence_number == sequence_number,
                    )
                    .with_for_update()
                )
                if existing_model is None:
                    step = RunStep.create(
                        run_id=run_id,
                        sequence_number=sequence_number,
                        node_name=node_name,
                        input=input,
                        idempotency_key=f"{run_id}:{sequence_number}:{node_name}",
                    )
                    step.start()
                    await unit_of_work.steps.add(step)
                else:
                    if (
                        existing_model.node_name != node_name
                        or existing_model.status
                        not in {RunStepStatus.RUNNING, RunStepStatus.FAILED}
                    ):
                        raise WorkflowStateError(
                            "Existing Run step cannot be safely resumed"
                        )
                    existing_model.status = RunStepStatus.RUNNING
                    existing_model.input = input
                    existing_model.output = None
                    existing_model.error = None
                    existing_model.started_at = datetime.now(UTC)
                    existing_model.finished_at = None
                    step = SqlAlchemyRunStepRepository._to_entity(existing_model)
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.STEP_STARTED,
                        payload={
                            "sequence_number": sequence_number,
                            "node_name": node_name,
                        },
                    )
                )
                await unit_of_work.commit()
        return step

    async def complete_step(self, step: RunStep, *, output: dict[str, object]) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                stored_step = await unit_of_work.steps.get(step.id)
                if stored_step is None:
                    raise WorkflowStateError(f"Run step {step.id} was not found")
                run = await self._get_run_for_update(session, step.run_id)
                if run.status is RunStatus.CANCELLED:
                    if stored_step.status is RunStepStatus.RUNNING:
                        stored_step.fail("Run was cancelled")
                        await unit_of_work.steps.update(stored_step)
                        await unit_of_work.commit()
                    raise WorkflowCancelledError(f"Run {run.id} was cancelled")
                if stored_step.sequence_number != run.current_step + 1:
                    raise WorkflowStateError("Run step sequence is out of order")
                expected_version = run.version
                stored_step.complete(output)
                run.advance_step()
                await unit_of_work.steps.update(stored_step)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    workflow_step_completed_event(
                        stored_step,
                        agent_id=run.agent_id,
                        correlation_id=run.id,
                    )
                )
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.STEP_COMPLETED,
                        payload={
                            "sequence_number": stored_step.sequence_number,
                            "node_name": stored_step.node_name,
                        },
                    )
                )
                semantic_event = _semantic_step_event(stored_step, output)
                if semantic_event is not None:
                    await unit_of_work.events.add(semantic_event)
                await unit_of_work.commit()

    async def fail_step(self, step: RunStep, *, error: str) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                stored_step = await unit_of_work.steps.get(step.id)
                if stored_step is None:
                    raise WorkflowStateError(f"Run step {step.id} was not found")
                if stored_step.status is not RunStepStatus.RUNNING:
                    return
                stored_step.fail(error)
                await unit_of_work.steps.update(stored_step)
                await unit_of_work.commit()

    async def mark_completed(
        self,
        run_id: UUID,
        *,
        result: dict[str, object],
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                if run.status is RunStatus.CANCELLED:
                    raise WorkflowCancelledError(f"Run {run.id} was cancelled")
                expected_version = run.version
                run.complete(result)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    run_status_event(
                        run,
                        correlation_id=correlation_id,
                        causation_id=causation_id,
                    )
                )
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.RUN_COMPLETED,
                        payload={
                            "status": run.status.value,
                            "current_step": run.current_step,
                        },
                    )
                )
                await unit_of_work.commit()

    async def mark_failed(
        self,
        run_id: UUID,
        *,
        error: str,
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                if run.status in {
                    RunStatus.COMPLETED,
                    RunStatus.FAILED,
                    RunStatus.CANCELLED,
                    RunStatus.TIMED_OUT,
                }:
                    return
                expected_version = run.version
                run.fail(error)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    run_status_event(
                        run,
                        correlation_id=correlation_id,
                        causation_id=causation_id,
                    )
                )
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.RUN_FAILED,
                        payload={"status": run.status.value},
                    )
                )
                await unit_of_work.commit()

    async def mark_timed_out(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                if run.status in {
                    RunStatus.COMPLETED,
                    RunStatus.FAILED,
                    RunStatus.CANCELLED,
                    RunStatus.TIMED_OUT,
                }:
                    return
                expected_version = run.version
                run.time_out()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    run_status_event(
                        run,
                        correlation_id=correlation_id,
                        causation_id=causation_id,
                    )
                )
                await unit_of_work.events.add(
                    RunStreamEvent.create(
                        run_id=run.id,
                        event_type=RunStreamEventType.RUN_FAILED,
                        payload={"status": run.status.value},
                    )
                )
                await unit_of_work.commit()

    async def mark_waiting_for_user(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run_for_update(session, run_id)
                if run.status is RunStatus.CANCELLED:
                    raise WorkflowCancelledError(f"Run {run.id} was cancelled")
                expected_version = run.version
                run.wait_for_user()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.outbox.add(
                    run_status_event(
                        run,
                        correlation_id=correlation_id,
                        causation_id=causation_id,
                    )
                )
                await unit_of_work.commit()

    @staticmethod
    async def _get_run_for_update(session: AsyncSession, run_id: UUID) -> Run:
        model = await session.scalar(
            select(RunModel).where(RunModel.id == run_id).with_for_update()
        )
        if model is None:
            raise RunNotFoundError(run_id)
        return SqlAlchemyRunRepository._to_entity(model)


def _semantic_step_event(
    step: RunStep, output: dict[str, object]
) -> RunStreamEvent | None:
    if step.node_name == "plan":
        return RunStreamEvent.create(
            run_id=step.run_id,
            event_type=RunStreamEventType.PLAN_CREATED,
            payload={"sequence_number": step.sequence_number},
        )
    if step.node_name == "generate_final_answer":
        answer = output.get("final_answer")
        return RunStreamEvent.create(
            run_id=step.run_id,
            event_type=RunStreamEventType.ANSWER_GENERATED,
            payload={"answer": answer},
        )
    return None
