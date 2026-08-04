from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol, Self
from uuid import UUID

from agentflow.messaging.outbox import OutboxRepository
from agentflow.runs.domain.entities import Run, RunStep
from agentflow.runs.events import RunStreamEventRepository


@dataclass(frozen=True, slots=True)
class AgentRunConfiguration:
    is_active: bool
    max_steps: int


class AgentRunConfigurationRepository(Protocol):
    async def get(self, agent_id: UUID) -> AgentRunConfiguration | None: ...


class RunRepository(Protocol):
    async def add(self, run: Run) -> None: ...

    async def get(self, run_id: UUID) -> Run | None: ...

    async def update(self, run: Run, *, expected_version: int) -> None: ...


class RunStepRepository(Protocol):
    async def add(self, step: RunStep) -> None: ...

    async def get(self, step_id: UUID) -> RunStep | None: ...

    async def update(self, step: RunStep) -> None: ...

    async def list_for_run(self, run_id: UUID) -> Sequence[RunStep]: ...


class RunUnitOfWork(Protocol):
    agent_configurations: AgentRunConfigurationRepository
    runs: RunRepository
    steps: RunStepRepository
    outbox: OutboxRepository
    events: RunStreamEventRepository

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None: ...

    async def commit(self) -> None: ...
