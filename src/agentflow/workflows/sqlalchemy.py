from typing import cast
from uuid import UUID

from sqlalchemy import select

from agentflow.agents.domain.entity import AgentStatus
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.runs.domain.entities import Run, RunStatus, RunStep
from agentflow.runs.domain.errors import (
    RunAgentNotActiveError,
    RunNotFoundError,
)
from agentflow.runs.infrastructure.models import RunModel
from agentflow.runs.infrastructure.unit_of_work import SqlAlchemyRunUnitOfWork
from agentflow.workflows.errors import (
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
                        AgentModel.status.label("agent_status"),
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
        if row.agent_status is not AgentStatus.ACTIVE:
            raise RunAgentNotActiveError(row.agent_id)
        if row.status is not RunStatus.QUEUED:
            raise WorkflowStateError(
                f"Run {run_id} must be queued before workflow execution"
            )
        return WorkflowRunContext(
            run_id=row.id,
            user_input=cast(dict[str, object], row.input),
            system_prompt=row.system_prompt,
            model=row.model,
            temperature=row.temperature,
            current_step=row.current_step,
            max_steps=row.max_steps,
            timeout_seconds=row.timeout_seconds,
            status=row.status,
            tool_names=tuple(row.tool_names),
        )

    async def mark_running(self, run_id: UUID) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                expected_version = run.version
                run.start()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    async def start_step(
        self, *, run_id: UUID, node_name: str, input: dict[str, object]
    ) -> RunStep:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                if run.status is not RunStatus.RUNNING:
                    raise WorkflowStateError("Run must be running to start a step")
                if run.current_step >= run.max_steps:
                    raise WorkflowMaxStepsExceededError("Run reached max_steps")
                sequence_number = run.current_step + 1
                step = RunStep.create(
                    run_id=run_id,
                    sequence_number=sequence_number,
                    node_name=node_name,
                    input=input,
                    idempotency_key=f"{run_id}:{sequence_number}:{node_name}",
                )
                step.start()
                await unit_of_work.steps.add(step)
                await unit_of_work.commit()
        return step

    async def complete_step(self, step: RunStep, *, output: dict[str, object]) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                stored_step = await unit_of_work.steps.get(step.id)
                if stored_step is None:
                    raise WorkflowStateError(f"Run step {step.id} was not found")
                run = await self._get_run(unit_of_work, step.run_id)
                if stored_step.sequence_number != run.current_step + 1:
                    raise WorkflowStateError("Run step sequence is out of order")
                expected_version = run.version
                stored_step.complete(output)
                run.advance_step()
                await unit_of_work.steps.update(stored_step)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    async def fail_step(self, step: RunStep, *, error: str) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                stored_step = await unit_of_work.steps.get(step.id)
                if stored_step is None:
                    raise WorkflowStateError(f"Run step {step.id} was not found")
                stored_step.fail(error)
                await unit_of_work.steps.update(stored_step)
                await unit_of_work.commit()

    async def mark_completed(self, run_id: UUID, *, result: dict[str, object]) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                expected_version = run.version
                run.complete(result)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    async def mark_failed(self, run_id: UUID, *, error: str) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                expected_version = run.version
                run.fail(error)
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    async def mark_timed_out(self, run_id: UUID) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                expected_version = run.version
                run.time_out()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    async def mark_waiting_for_user(self, run_id: UUID) -> None:
        async with self._session_factory() as session:
            unit_of_work = SqlAlchemyRunUnitOfWork(session)
            async with unit_of_work:
                run = await self._get_run(unit_of_work, run_id)
                expected_version = run.version
                run.wait_for_user()
                await unit_of_work.runs.update(run, expected_version=expected_version)
                await unit_of_work.commit()

    @staticmethod
    async def _get_run(unit_of_work: SqlAlchemyRunUnitOfWork, run_id: UUID) -> Run:
        run = await unit_of_work.runs.get(run_id)
        if run is None:
            raise RunNotFoundError(run_id)
        return run
