from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from agentflow.runs.domain.errors import (
    RunStatusTransitionError,
    RunStepStatusTransitionError,
    RunValidationError,
)


class RunStatus(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    WAITING_FOR_TOOL = "waiting_for_tool"
    WAITING_FOR_USER = "waiting_for_user"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    TIMED_OUT = "timed_out"


class RunStepStatus(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


TERMINAL_RUN_STATUSES = {
    RunStatus.COMPLETED,
    RunStatus.FAILED,
    RunStatus.CANCELLED,
    RunStatus.TIMED_OUT,
}

ALLOWED_RUN_TRANSITIONS: dict[RunStatus, set[RunStatus]] = {
    RunStatus.QUEUED: {
        RunStatus.RUNNING,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.TIMED_OUT,
    },
    RunStatus.RUNNING: {
        RunStatus.WAITING_FOR_TOOL,
        RunStatus.WAITING_FOR_USER,
        RunStatus.COMPLETED,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.TIMED_OUT,
    },
    RunStatus.WAITING_FOR_TOOL: {
        RunStatus.RUNNING,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.TIMED_OUT,
    },
    RunStatus.WAITING_FOR_USER: {
        RunStatus.RUNNING,
        RunStatus.FAILED,
        RunStatus.CANCELLED,
        RunStatus.TIMED_OUT,
    },
    RunStatus.COMPLETED: set(),
    RunStatus.FAILED: set(),
    RunStatus.CANCELLED: set(),
    RunStatus.TIMED_OUT: set(),
}


@dataclass(slots=True)
class Run:
    id: UUID
    agent_id: UUID
    input: dict[str, Any]
    status: RunStatus
    current_step: int
    max_steps: int
    result: dict[str, Any] | None
    error: str | None
    version: int
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None

    def __post_init__(self) -> None:
        if self.current_step < 0:
            raise RunValidationError("current_step must not be negative")
        if not 1 <= self.max_steps <= 50:
            raise RunValidationError("max_steps must be between 1 and 50")
        if self.current_step > self.max_steps:
            raise RunValidationError("current_step cannot exceed max_steps")
        if self.version < 1:
            raise RunValidationError("version must be greater than zero")

    @classmethod
    def create(cls, *, agent_id: UUID, input: dict[str, Any], max_steps: int) -> "Run":
        return cls(
            id=uuid4(),
            agent_id=agent_id,
            input=input,
            status=RunStatus.QUEUED,
            current_step=0,
            max_steps=max_steps,
            result=None,
            error=None,
            version=1,
            created_at=datetime.now(UTC),
            started_at=None,
            finished_at=None,
        )

    def start(self) -> None:
        self._transition(RunStatus.RUNNING)
        self.started_at = datetime.now(UTC)

    def wait_for_tool(self) -> None:
        self._transition(RunStatus.WAITING_FOR_TOOL)

    def wait_for_user(self) -> None:
        self._transition(RunStatus.WAITING_FOR_USER)

    def resume(self) -> None:
        self._transition(RunStatus.RUNNING)

    def advance_step(self) -> None:
        if self.status is not RunStatus.RUNNING:
            raise RunStatusTransitionError("Only a running run can advance")
        if self.current_step >= self.max_steps:
            raise RunStatusTransitionError("Run has reached max_steps")
        self.current_step += 1
        self.version += 1

    def complete(self, result: dict[str, Any]) -> None:
        self._transition(RunStatus.COMPLETED)
        self.result = result
        self.error = None
        self.finished_at = datetime.now(UTC)

    def fail(self, error: str) -> None:
        self._transition(RunStatus.FAILED)
        self.error = error
        self.finished_at = datetime.now(UTC)

    def cancel(self) -> None:
        self._transition(RunStatus.CANCELLED)
        self.finished_at = datetime.now(UTC)

    def time_out(self) -> None:
        self._transition(RunStatus.TIMED_OUT)
        self.error = "Run timed out"
        self.finished_at = datetime.now(UTC)

    def _transition(self, target: RunStatus) -> None:
        if target not in ALLOWED_RUN_TRANSITIONS[self.status]:
            raise RunStatusTransitionError(
                f"Cannot transition run from {self.status} to {target}"
            )
        self.status = target
        self.version += 1


@dataclass(slots=True)
class RunStep:
    id: UUID
    run_id: UUID
    sequence_number: int
    node_name: str
    status: RunStepStatus
    input: dict[str, Any]
    output: dict[str, Any] | None
    error: str | None
    idempotency_key: str
    started_at: datetime | None
    finished_at: datetime | None

    def __post_init__(self) -> None:
        self.node_name = self.node_name.strip()
        self.idempotency_key = self.idempotency_key.strip()
        if self.sequence_number < 1:
            raise RunValidationError("sequence_number must be greater than zero")
        if not self.node_name:
            raise RunValidationError("node_name must not be blank")
        if not self.idempotency_key:
            raise RunValidationError("idempotency_key must not be blank")

    @classmethod
    def create(
        cls,
        *,
        run_id: UUID,
        sequence_number: int,
        node_name: str,
        input: dict[str, Any],
        idempotency_key: str,
    ) -> "RunStep":
        return cls(
            id=uuid4(),
            run_id=run_id,
            sequence_number=sequence_number,
            node_name=node_name,
            status=RunStepStatus.PENDING,
            input=input,
            output=None,
            error=None,
            idempotency_key=idempotency_key,
            started_at=None,
            finished_at=None,
        )

    def start(self) -> None:
        if self.status is not RunStepStatus.PENDING:
            self._raise_transition(RunStepStatus.RUNNING)
        self.status = RunStepStatus.RUNNING
        self.started_at = datetime.now(UTC)

    def complete(self, output: dict[str, Any]) -> None:
        if self.status is not RunStepStatus.RUNNING:
            self._raise_transition(RunStepStatus.COMPLETED)
        self.status = RunStepStatus.COMPLETED
        self.output = output
        self.error = None
        self.finished_at = datetime.now(UTC)

    def fail(self, error: str) -> None:
        if self.status is not RunStepStatus.RUNNING:
            self._raise_transition(RunStepStatus.FAILED)
        self.status = RunStepStatus.FAILED
        self.error = error
        self.finished_at = datetime.now(UTC)

    def _raise_transition(self, target: RunStepStatus) -> None:
        raise RunStepStatusTransitionError(
            f"Cannot transition run step from {self.status} to {target}"
        )
