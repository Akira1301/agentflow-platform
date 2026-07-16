from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.agents.domain.entity import Agent, AgentStatus
from agentflow.agents.domain.errors import AgentVersionConflictError
from agentflow.agents.infrastructure.models import AgentModel


class SqlAlchemyAgentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, agent: Agent) -> None:
        self._session.add(self._to_model(agent))
        await self._session.flush()

    async def get(self, agent_id: UUID) -> Agent | None:
        model = await self._session.get(AgentModel, agent_id)
        return None if model is None else self._to_entity(model)

    async def list(
        self, *, offset: int, limit: int, status: AgentStatus | None
    ) -> tuple[Sequence[Agent], int]:
        filters = () if status is None else (AgentModel.status == status,)
        total = await self._session.scalar(
            select(func.count()).select_from(AgentModel).where(*filters)
        )
        result = await self._session.scalars(
            select(AgentModel)
            .where(*filters)
            .order_by(AgentModel.created_at, AgentModel.id)
            .offset(offset)
            .limit(limit)
        )
        return tuple(self._to_entity(model) for model in result), total or 0

    async def update(self, agent: Agent, *, expected_version: int) -> None:
        result = await self._session.execute(
            update(AgentModel)
            .where(
                AgentModel.id == agent.id,
                AgentModel.version == expected_version,
            )
            .values(
                name=agent.name,
                description=agent.description,
                system_prompt=agent.system_prompt,
                model=agent.model,
                temperature=agent.temperature,
                max_steps=agent.max_steps,
                timeout_seconds=agent.timeout_seconds,
                tool_names=list(agent.tool_names),
                status=agent.status,
                version=agent.version,
                updated_at=agent.updated_at,
            )
        )
        if result.rowcount != 1:
            raise AgentVersionConflictError

    async def delete(self, agent_id: UUID, *, expected_version: int) -> None:
        result = await self._session.execute(
            delete(AgentModel).where(
                AgentModel.id == agent_id,
                AgentModel.version == expected_version,
            )
        )
        if result.rowcount != 1:
            raise AgentVersionConflictError

    @staticmethod
    def _to_model(agent: Agent) -> AgentModel:
        return AgentModel(
            id=agent.id,
            name=agent.name,
            description=agent.description,
            system_prompt=agent.system_prompt,
            model=agent.model,
            temperature=agent.temperature,
            max_steps=agent.max_steps,
            timeout_seconds=agent.timeout_seconds,
            tool_names=list(agent.tool_names),
            status=agent.status,
            version=agent.version,
            created_at=agent.created_at,
            updated_at=agent.updated_at,
        )

    @staticmethod
    def _to_entity(model: AgentModel) -> Agent:
        return Agent(
            id=model.id,
            name=model.name,
            description=model.description,
            system_prompt=model.system_prompt,
            model=model.model,
            temperature=model.temperature,
            max_steps=model.max_steps,
            timeout_seconds=model.timeout_seconds,
            status=model.status,
            version=model.version,
            created_at=model.created_at,
            updated_at=model.updated_at,
            tool_names=tuple(model.tool_names),
        )
