from datetime import UTC, datetime
from typing import Any, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field

SCHEMA_VERSION = 1

RUN_REQUESTED = "agent.run.requested"
RUN_STARTED = "agent.run.started"
RUN_COMPLETED = "agent.run.completed"
RUN_FAILED = "agent.run.failed"
RUN_TIMED_OUT = "agent.run.timed_out"
RUN_CANCELLED = "agent.run.cancelled"
RUN_WAITING_FOR_USER = "agent.run.waiting_for_user"
RUN_DEAD_LETTERED = "agent.run.dead_lettered"


class RunRequestedPayload(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_id: UUID
    agent_id: UUID


class RunEventPayload(BaseModel):
    model_config = ConfigDict(frozen=True)

    run_id: UUID
    agent_id: UUID
    status: str
    current_step: int
    result: dict[str, Any] | None = None
    error: str | None = None
    duration_ms: float | None = None


class DeadLetterPayload(BaseModel):
    model_config = ConfigDict(frozen=True)

    source_topic: str
    source_partition: int
    source_offset: int
    raw_message: str
    error: str


class MessageEnvelope[PayloadT: BaseModel](BaseModel):
    model_config = ConfigDict(frozen=True)

    schema_version: Literal[1] = SCHEMA_VERSION
    event_id: UUID = Field(default_factory=uuid4)
    message_type: str = Field(min_length=1)
    correlation_id: UUID
    causation_id: UUID | None = None
    occurred_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    payload: PayloadT
