from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4


class ToolCallStatus(StrEnum):
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"
    TIMED_OUT = "timed_out"


@dataclass(slots=True)
class ToolCall:
    id: UUID
    tool_name: str
    input: dict[str, Any]
    status: ToolCallStatus
    output: dict[str, Any] | None
    error: str | None
    attempt_count: int
    duration_ms: int | None
    created_at: datetime
    finished_at: datetime | None
    run_id: UUID | None = None

    @classmethod
    def start(
        cls, *, tool_name: str, input: dict[str, Any], run_id: UUID | None = None
    ) -> "ToolCall":
        return cls(
            id=uuid4(),
            tool_name=tool_name,
            input=input,
            status=ToolCallStatus.RUNNING,
            output=None,
            error=None,
            attempt_count=0,
            duration_ms=None,
            created_at=datetime.now(UTC),
            finished_at=None,
            run_id=run_id,
        )

    def complete(
        self, *, output: dict[str, Any], attempt_count: int, duration_ms: int
    ) -> None:
        self.status = ToolCallStatus.COMPLETED
        self.output = output
        self.attempt_count = attempt_count
        self.duration_ms = duration_ms
        self.finished_at = datetime.now(UTC)

    def fail(
        self,
        *,
        error: str,
        attempt_count: int,
        duration_ms: int,
        timed_out: bool,
    ) -> None:
        self.status = ToolCallStatus.TIMED_OUT if timed_out else ToolCallStatus.FAILED
        self.error = error
        self.attempt_count = attempt_count
        self.duration_ms = duration_ms
        self.finished_at = datetime.now(UTC)
