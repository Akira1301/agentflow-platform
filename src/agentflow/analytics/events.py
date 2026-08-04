from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field, TypeAdapter

ANALYTICS_LLM_CALL = "analytics.llm_call"
ANALYTICS_TOOL_CALL = "analytics.tool_call"
ANALYTICS_WORKFLOW_STEP_COMPLETED = "analytics.workflow_step.completed"
ANALYTICS_RUN_EVENT = "analytics.run_event"


class AnalyticsEvent(BaseModel):
    model_config = ConfigDict(frozen=True)

    event_id: UUID = Field(default_factory=uuid4)
    event_type: str
    created_at: datetime = Field(default_factory=lambda: datetime.now(UTC))


class LLMCallEvent(AnalyticsEvent):
    event_type: Literal["analytics.llm_call"] = ANALYTICS_LLM_CALL
    run_id: UUID
    agent_id: UUID
    provider: str
    model: str
    prompt_tokens: int = 0
    completion_tokens: int = 0
    duration_ms: float
    estimated_cost: float = 0
    status: Literal["completed", "failed"]
    error_type: str | None = None


class ToolCallEvent(AnalyticsEvent):
    event_type: Literal["analytics.tool_call"] = ANALYTICS_TOOL_CALL
    run_id: UUID
    agent_id: UUID
    tool_name: str
    duration_ms: float
    status: str
    retry_count: int
    error_type: str | None = None


class WorkflowStepCompletedEvent(AnalyticsEvent):
    event_type: Literal["analytics.workflow_step.completed"] = (
        ANALYTICS_WORKFLOW_STEP_COMPLETED
    )
    run_id: UUID
    agent_id: UUID
    node_name: str
    sequence_number: int
    duration_ms: float


class RunAnalyticsEvent(AnalyticsEvent):
    event_type: Literal["analytics.run_event"] = ANALYTICS_RUN_EVENT
    run_id: UUID
    agent_id: UUID
    status: Literal["completed", "failed"]
    duration_ms: float
    step_count: int


TelemetryEvent = Annotated[
    LLMCallEvent | ToolCallEvent | WorkflowStepCompletedEvent | RunAnalyticsEvent,
    Field(discriminator="event_type"),
]
telemetry_event_adapter = TypeAdapter(TelemetryEvent)
