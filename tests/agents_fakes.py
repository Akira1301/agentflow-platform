from copy import deepcopy
from uuid import UUID

from agentflow.agents.domain.entity import Agent, AgentStatus
from agentflow.agents.domain.errors import AgentVersionConflictError


class InMemoryAgentRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, Agent] = {}

    async def add(self, agent: Agent) -> None:
        self.items[agent.id] = deepcopy(agent)

    async def get(self, agent_id: UUID) -> Agent | None:
        agent = self.items.get(agent_id)
        return None if agent is None else deepcopy(agent)

    async def list(
        self, *, offset: int, limit: int, status: AgentStatus | None
    ) -> tuple[tuple[Agent, ...], int]:
        agents = sorted(self.items.values(), key=lambda agent: agent.created_at)
        if status is not None:
            agents = [agent for agent in agents if agent.status is status]
        return tuple(deepcopy(agents[offset : offset + limit])), len(agents)

    async def update(self, agent: Agent, *, expected_version: int) -> None:
        stored = self.items.get(agent.id)
        if stored is None or stored.version != expected_version:
            raise AgentVersionConflictError
        self.items[agent.id] = deepcopy(agent)

    async def delete(self, agent_id: UUID, *, expected_version: int) -> None:
        stored = self.items.get(agent_id)
        if stored is None or stored.version != expected_version:
            raise AgentVersionConflictError
        del self.items[agent_id]


class InMemoryAgentUnitOfWork:
    def __init__(self) -> None:
        self.agents = InMemoryAgentRepository()

    async def __aenter__(self) -> "InMemoryAgentUnitOfWork":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None:
        return None

    async def commit(self) -> None:
        return None
