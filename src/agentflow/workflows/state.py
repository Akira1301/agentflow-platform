from typing import TypedDict
from uuid import UUID

from agentflow.llm.models import LLMMessage
from agentflow.runs.domain.entities import RunStatus
from agentflow.workflows.schemas import (
    ActionSelection,
    AvailableTool,
    FinalAnswer,
    PlanOutput,
)


class WorkflowState(TypedDict):
    run_id: UUID
    user_input: dict[str, object]
    system_prompt: str
    messages: list[LLMMessage]
    plan: PlanOutput | None
    current_step: int
    max_steps: int
    final_answer: FinalAnswer | None
    errors: list[str]
    status: RunStatus
    allowed_tool_names: tuple[str, ...]
    available_tools: list[AvailableTool]
    selected_action: ActionSelection | None
    tool_result: str | None
    tool_call_count: int
    max_tool_calls: int
    tokens_used: int
    token_budget: int
