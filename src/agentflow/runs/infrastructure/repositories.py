from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.agents.domain.entity import AgentStatus
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.runs.domain.entities import Run, RunStep
from agentflow.runs.domain.errors import RunVersionConflictError
from agentflow.runs.domain.repository import AgentRunConfiguration
from agentflow.runs.infrastructure.models import RunModel, RunStepModel


class SqlAlchemyAgentRunConfigurationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def get(self, agent_id: UUID) -> AgentRunConfiguration | None:
        row = (
            await self._session.execute(
                select(AgentModel.status, AgentModel.max_steps)
                .where(AgentModel.id == agent_id)
                .with_for_update()
            )
        ).one_or_none()
        if row is None:
            return None
        return AgentRunConfiguration(
            is_active=row.status is AgentStatus.ACTIVE,
            max_steps=row.max_steps,
        )


class SqlAlchemyRunRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, run: Run) -> None:
        self._session.add(self._to_model(run))
        await self._session.flush()

    async def get(self, run_id: UUID) -> Run | None:
        model = await self._session.get(RunModel, run_id)
        return None if model is None else self._to_entity(model)

    async def update(self, run: Run, *, expected_version: int) -> None:
        result = await self._session.execute(
            update(RunModel)
            .where(RunModel.id == run.id, RunModel.version == expected_version)
            .values(
                status=run.status,
                current_step=run.current_step,
                result=run.result,
                error=run.error,
                version=run.version,
                started_at=run.started_at,
                finished_at=run.finished_at,
            )
        )
        if result.rowcount != 1:
            raise RunVersionConflictError

    @staticmethod
    def _to_model(run: Run) -> RunModel:
        return RunModel(
            id=run.id,
            agent_id=run.agent_id,
            input=run.input,
            status=run.status,
            current_step=run.current_step,
            max_steps=run.max_steps,
            result=run.result,
            error=run.error,
            version=run.version,
            created_at=run.created_at,
            started_at=run.started_at,
            finished_at=run.finished_at,
        )

    @staticmethod
    def _to_entity(model: RunModel) -> Run:
        return Run(
            id=model.id,
            agent_id=model.agent_id,
            input=model.input,
            status=model.status,
            current_step=model.current_step,
            max_steps=model.max_steps,
            result=model.result,
            error=model.error,
            version=model.version,
            created_at=model.created_at,
            started_at=model.started_at,
            finished_at=model.finished_at,
        )


class SqlAlchemyRunStepRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, step: RunStep) -> None:
        self._session.add(self._to_model(step))
        await self._session.flush()

    async def get(self, step_id: UUID) -> RunStep | None:
        model = await self._session.get(RunStepModel, step_id)
        return None if model is None else self._to_entity(model)

    async def update(self, step: RunStep) -> None:
        result = await self._session.execute(
            update(RunStepModel)
            .where(RunStepModel.id == step.id)
            .values(
                status=step.status,
                output=step.output,
                error=step.error,
                started_at=step.started_at,
                finished_at=step.finished_at,
            )
        )
        if result.rowcount != 1:
            raise ValueError(f"Run step {step.id} was not found")

    async def list_for_run(self, run_id: UUID) -> Sequence[RunStep]:
        result = await self._session.scalars(
            select(RunStepModel)
            .where(RunStepModel.run_id == run_id)
            .order_by(RunStepModel.sequence_number)
        )
        return tuple(self._to_entity(model) for model in result)

    @staticmethod
    def _to_model(step: RunStep) -> RunStepModel:
        return RunStepModel(
            id=step.id,
            run_id=step.run_id,
            sequence_number=step.sequence_number,
            node_name=step.node_name,
            status=step.status,
            input=step.input,
            output=step.output,
            error=step.error,
            idempotency_key=step.idempotency_key,
            started_at=step.started_at,
            finished_at=step.finished_at,
        )

    @staticmethod
    def _to_entity(model: RunStepModel) -> RunStep:
        return RunStep(
            id=model.id,
            run_id=model.run_id,
            sequence_number=model.sequence_number,
            node_name=model.node_name,
            status=model.status,
            input=model.input,
            output=model.output,
            error=model.error,
            idempotency_key=model.idempotency_key,
            started_at=model.started_at,
            finished_at=model.finished_at,
        )
