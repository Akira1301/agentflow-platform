from copy import deepcopy
from uuid import UUID

from agentflow.runs.domain.entities import Run, RunStep
from agentflow.runs.domain.errors import RunVersionConflictError
from agentflow.runs.domain.repository import AgentRunConfiguration


class InMemoryAgentRunConfigurationRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, AgentRunConfiguration] = {}

    async def get(self, agent_id: UUID) -> AgentRunConfiguration | None:
        return self.items.get(agent_id)


class InMemoryRunRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, Run] = {}

    async def add(self, run: Run) -> None:
        self.items[run.id] = deepcopy(run)

    async def get(self, run_id: UUID) -> Run | None:
        run = self.items.get(run_id)
        return None if run is None else deepcopy(run)

    async def update(self, run: Run, *, expected_version: int) -> None:
        stored = self.items.get(run.id)
        if stored is None or stored.version != expected_version:
            raise RunVersionConflictError
        self.items[run.id] = deepcopy(run)


class InMemoryRunStepRepository:
    def __init__(self) -> None:
        self.items: list[RunStep] = []

    async def add(self, step: RunStep) -> None:
        self.items.append(deepcopy(step))

    async def get(self, step_id: UUID) -> RunStep | None:
        return next((deepcopy(step) for step in self.items if step.id == step_id), None)

    async def update(self, step: RunStep) -> None:
        for index, stored in enumerate(self.items):
            if stored.id == step.id:
                self.items[index] = deepcopy(step)
                return
        raise ValueError(f"Run step {step.id} was not found")

    async def list_for_run(self, run_id: UUID) -> tuple[RunStep, ...]:
        steps = sorted(
            (step for step in self.items if step.run_id == run_id),
            key=lambda step: step.sequence_number,
        )
        return tuple(deepcopy(steps))


class InMemoryRunUnitOfWork:
    def __init__(self) -> None:
        self.agent_configurations = InMemoryAgentRunConfigurationRepository()
        self.runs = InMemoryRunRepository()
        self.steps = InMemoryRunStepRepository()

    async def __aenter__(self) -> "InMemoryRunUnitOfWork":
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
