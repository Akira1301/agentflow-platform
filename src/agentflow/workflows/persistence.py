from dataclasses import dataclass
from typing import Protocol
from uuid import UUID

from agentflow.runs.domain.entities import RunStatus, RunStep


@dataclass(frozen=True, slots=True)
class WorkflowRunContext:
    run_id: UUID
    user_input: dict[str, object]
    system_prompt: str
    model: str
    temperature: float
    current_step: int
    max_steps: int
    timeout_seconds: int
    status: RunStatus
    tool_names: tuple[str, ...]


class WorkflowPersistence(Protocol):
    async def load_run_context(self, run_id: UUID) -> WorkflowRunContext: ...

    async def mark_running(self, run_id: UUID) -> None: ...

    async def start_step(
        self, *, run_id: UUID, node_name: str, input: dict[str, object]
    ) -> RunStep: ...

    async def complete_step(
        self, step: RunStep, *, output: dict[str, object]
    ) -> None: ...

    async def fail_step(self, step: RunStep, *, error: str) -> None: ...

    async def mark_completed(
        self, run_id: UUID, *, result: dict[str, object]
    ) -> None: ...

    async def mark_failed(self, run_id: UUID, *, error: str) -> None: ...

    async def mark_timed_out(self, run_id: UUID) -> None: ...

    async def mark_waiting_for_user(self, run_id: UUID) -> None: ...
