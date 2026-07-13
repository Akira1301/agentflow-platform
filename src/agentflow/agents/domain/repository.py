from collections.abc import Sequence
from typing import Protocol, Self
from uuid import UUID

from agentflow.agents.domain.entity import Agent, AgentStatus


class AgentRepository(Protocol):
    async def add(self, agent: Agent) -> None: ...

    async def get(self, agent_id: UUID) -> Agent | None: ...

    async def list(
        self, *, offset: int, limit: int, status: AgentStatus | None
    ) -> tuple[Sequence[Agent], int]: ...

    async def update(self, agent: Agent, *, expected_version: int) -> None: ...

    async def delete(self, agent_id: UUID, *, expected_version: int) -> None: ...


class AgentUnitOfWork(Protocol):
    agents: AgentRepository

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None: ...

    async def commit(self) -> None: ...
