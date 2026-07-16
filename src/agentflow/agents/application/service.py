from dataclasses import dataclass
from uuid import UUID

from agentflow.agents.domain.entity import Agent, AgentStatus
from agentflow.agents.domain.errors import (
    ActiveAgentDeletionError,
    AgentNotFoundError,
    AgentVersionConflictError,
)
from agentflow.agents.domain.repository import AgentUnitOfWork


@dataclass(frozen=True, slots=True)
class AgentPage:
    items: tuple[Agent, ...]
    total: int
    offset: int
    limit: int


class AgentService:
    def __init__(self, unit_of_work: AgentUnitOfWork) -> None:
        self._unit_of_work = unit_of_work

    async def create(
        self,
        *,
        name: str,
        description: str,
        system_prompt: str,
        model: str,
        temperature: float,
        max_steps: int,
        timeout_seconds: int,
        tool_names: tuple[str, ...] = (),
    ) -> Agent:
        agent = Agent.create(
            name=name,
            description=description,
            system_prompt=system_prompt,
            model=model,
            temperature=temperature,
            max_steps=max_steps,
            timeout_seconds=timeout_seconds,
            tool_names=tool_names,
        )
        async with self._unit_of_work as unit_of_work:
            await unit_of_work.agents.add(agent)
            await unit_of_work.commit()
        return agent

    async def get(self, agent_id: UUID) -> Agent:
        async with self._unit_of_work as unit_of_work:
            return await self._get_or_raise(unit_of_work, agent_id)

    async def list(
        self,
        *,
        offset: int,
        limit: int,
        status: AgentStatus | None,
    ) -> AgentPage:
        async with self._unit_of_work as unit_of_work:
            agents, total = await unit_of_work.agents.list(
                offset=offset, limit=limit, status=status
            )
        return AgentPage(tuple(agents), total, offset, limit)

    async def update(
        self,
        agent_id: UUID,
        *,
        expected_version: int,
        name: str | None = None,
        description: str | None = None,
        system_prompt: str | None = None,
        model: str | None = None,
        temperature: float | None = None,
        max_steps: int | None = None,
        timeout_seconds: int | None = None,
        tool_names: tuple[str, ...] | None = None,
    ) -> Agent:
        async with self._unit_of_work as unit_of_work:
            agent = await self._get_or_raise(unit_of_work, agent_id)
            self._ensure_version(agent, expected_version)
            agent.update(
                name=name,
                description=description,
                system_prompt=system_prompt,
                model=model,
                temperature=temperature,
                max_steps=max_steps,
                timeout_seconds=timeout_seconds,
                tool_names=tool_names,
            )
            await unit_of_work.agents.update(agent, expected_version=expected_version)
            await unit_of_work.commit()
        return agent

    async def activate(self, agent_id: UUID, *, expected_version: int) -> Agent:
        return await self._change_status(
            agent_id, expected_version=expected_version, activate=True
        )

    async def deactivate(self, agent_id: UUID, *, expected_version: int) -> Agent:
        return await self._change_status(
            agent_id, expected_version=expected_version, activate=False
        )

    async def delete(self, agent_id: UUID, *, expected_version: int) -> None:
        async with self._unit_of_work as unit_of_work:
            agent = await self._get_or_raise(unit_of_work, agent_id)
            self._ensure_version(agent, expected_version)
            if agent.status is AgentStatus.ACTIVE:
                raise ActiveAgentDeletionError
            await unit_of_work.agents.delete(
                agent_id, expected_version=expected_version
            )
            await unit_of_work.commit()

    async def _change_status(
        self, agent_id: UUID, *, expected_version: int, activate: bool
    ) -> Agent:
        async with self._unit_of_work as unit_of_work:
            agent = await self._get_or_raise(unit_of_work, agent_id)
            self._ensure_version(agent, expected_version)
            if activate:
                agent.activate()
            else:
                agent.deactivate()
            await unit_of_work.agents.update(agent, expected_version=expected_version)
            await unit_of_work.commit()
        return agent

    @staticmethod
    async def _get_or_raise(unit_of_work: AgentUnitOfWork, agent_id: UUID) -> Agent:
        agent = await unit_of_work.agents.get(agent_id)
        if agent is None:
            raise AgentNotFoundError(agent_id)
        return agent

    @staticmethod
    def _ensure_version(agent: Agent, expected_version: int) -> None:
        if agent.version != expected_version:
            raise AgentVersionConflictError
