from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID


class RunStreamEventType(StrEnum):
    RUN_STARTED = "run.started"
    PLAN_CREATED = "plan.created"
    STEP_STARTED = "step.started"
    STEP_COMPLETED = "step.completed"
    TOOL_STARTED = "tool.started"
    TOOL_COMPLETED = "tool.completed"
    TOOL_FAILED = "tool.failed"
    ANSWER_GENERATED = "answer.generated"
    RUN_COMPLETED = "run.completed"
    RUN_FAILED = "run.failed"
    RUN_CANCELLED = "run.cancelled"


@dataclass(frozen=True, slots=True)
class RunStreamEvent:
    id: int | None
    run_id: UUID
    event_type: RunStreamEventType
    payload: dict[str, Any]
    created_at: datetime

    @classmethod
    def create(
        cls,
        *,
        run_id: UUID,
        event_type: RunStreamEventType,
        payload: dict[str, Any],
    ) -> "RunStreamEvent":
        return cls(
            id=None,
            run_id=run_id,
            event_type=event_type,
            payload=payload,
            created_at=datetime.now(UTC),
        )


class RunStreamEventRepository(Protocol):
    async def add(self, event: RunStreamEvent) -> None: ...
