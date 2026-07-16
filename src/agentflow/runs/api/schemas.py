from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from agentflow.runs.domain.entities import RunStatus, RunStepStatus


class RunCreate(BaseModel):
    agent_id: UUID
    input: dict[str, Any] = Field(default_factory=dict)


class RunVersionRequest(BaseModel):
    version: int = Field(ge=1)


class RunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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


class RunStepResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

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
