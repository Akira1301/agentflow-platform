from uuid import uuid4

import pytest
from pydantic import BaseModel

from agentflow.runs.domain.entities import RunStatus, RunStep
from agentflow.tools.registry import ToolRegistry
from agentflow.workflows.checkpoint import restore_checkpoint
from agentflow.workflows.errors import WorkflowUnsafeResumeError
from agentflow.workflows.schemas import ActionSelection, ActionType
from agentflow.workflows.state import WorkflowState


class EmptyInput(BaseModel):
    pass


class EmptyOutput(BaseModel):
    ok: bool


class NonIdempotentTool:
    name = "side_effect"
    description = "Performs a non-idempotent side effect"
    input_schema = EmptyInput
    output_schema = EmptyOutput
    timeout_seconds = 1
    idempotent = False
    sensitive_fields: frozenset[str] = frozenset()

    async def execute(self, parameters: EmptyInput) -> EmptyOutput:
        return EmptyOutput(ok=True)


def test_incomplete_non_idempotent_tool_call_is_not_repeated() -> None:
    run_id = uuid4()
    action = ActionSelection(
        action=ActionType.CALL_TOOL,
        reason="side effect required",
        tool_name="side_effect",
        arguments={},
    )
    selected = RunStep.create(
        run_id=run_id,
        sequence_number=1,
        node_name="select_action",
        input={},
        idempotency_key="select",
    )
    selected.start()
    selected.complete(output={"selected_action": action.model_dump(mode="json")})
    executing = RunStep.create(
        run_id=run_id,
        sequence_number=2,
        node_name="execute_tool",
        input={},
        idempotency_key="execute",
    )
    executing.start()
    registry = ToolRegistry()
    registry.register(NonIdempotentTool())
    state = WorkflowState(
        run_id=run_id,
        user_input={},
        system_prompt="system",
        messages=[],
        plan=None,
        current_step=1,
        max_steps=10,
        final_answer=None,
        errors=[],
        status=RunStatus.RUNNING,
        allowed_tool_names=("side_effect",),
        available_tools=[],
        selected_action=None,
        tool_result=None,
        tool_call_count=0,
        max_tool_calls=3,
        tokens_used=0,
        token_budget=1000,
    )

    with pytest.raises(WorkflowUnsafeResumeError):
        restore_checkpoint(state, (selected, executing), tool_registry=registry)
