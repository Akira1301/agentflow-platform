from dataclasses import dataclass

from agentflow.llm.models import LLMMessage, MessageRole
from agentflow.runs.domain.entities import RunStatus, RunStep, RunStepStatus
from agentflow.tools.exceptions import ToolNotFoundError
from agentflow.tools.registry import ToolRegistry
from agentflow.workflows.errors import (
    WorkflowStateError,
    WorkflowUnsafeResumeError,
)
from agentflow.workflows.schemas import (
    ActionSelection,
    ActionType,
    AvailableTool,
    FinalAnswer,
    PlanOutput,
)
from agentflow.workflows.state import WorkflowState


@dataclass(frozen=True, slots=True)
class WorkflowCheckpoint:
    state: WorkflowState
    entry_node: str | None


def restore_checkpoint(
    initial_state: WorkflowState,
    steps: tuple[RunStep, ...],
    *,
    tool_registry: ToolRegistry,
) -> WorkflowCheckpoint:
    state = WorkflowState(**initial_state)
    completed = [step for step in steps if step.status is RunStepStatus.COMPLETED]
    if len(completed) != state["current_step"]:
        raise WorkflowStateError("Persisted workflow checkpoint is inconsistent")
    for step in completed:
        if step.output is None:
            raise WorkflowStateError("Completed Run step has no checkpoint output")
        _apply_output(state, step.output)

    incomplete = [step for step in steps if step.status is not RunStepStatus.COMPLETED]
    if len(incomplete) > 1:
        raise WorkflowStateError("Workflow has multiple incomplete Run steps")
    if incomplete:
        step = incomplete[0]
        if step.sequence_number != state["current_step"] + 1:
            raise WorkflowStateError("Incomplete Run step is out of order")
        _ensure_node_can_be_repeated(step.node_name, state, tool_registry)
        return WorkflowCheckpoint(state=state, entry_node=step.node_name)

    if not completed:
        return WorkflowCheckpoint(state=state, entry_node="load_context")
    return WorkflowCheckpoint(
        state=state,
        entry_node=_next_node(completed[-1].node_name, state),
    )


def _apply_output(state: WorkflowState, output: dict[str, object]) -> None:
    if "messages" in output:
        state["messages"] = [_message(item) for item in _list(output["messages"])]
    if "available_tools" in output:
        state["available_tools"] = [
            AvailableTool.model_validate(item)
            for item in _list(output["available_tools"])
        ]
    if "plan" in output and output["plan"] is not None:
        state["plan"] = PlanOutput.model_validate(output["plan"])
    if "selected_action" in output and output["selected_action"] is not None:
        state["selected_action"] = ActionSelection.model_validate(
            output["selected_action"]
        )
    if "final_answer" in output and output["final_answer"] is not None:
        state["final_answer"] = FinalAnswer.model_validate(output["final_answer"])
    if "status" in output:
        state["status"] = RunStatus(str(output["status"]))
    if "tool_result" in output:
        value = output["tool_result"]
        state["tool_result"] = None if value is None else str(value)
    for key in ("tool_call_count", "tokens_used"):
        if key in output:
            state[key] = int(output[key])  # type: ignore[literal-required]


def _next_node(node_name: str, state: WorkflowState) -> str | None:
    if node_name == "load_context":
        return "plan"
    if node_name == "plan":
        return "select_action"
    if node_name == "select_action":
        action = state["selected_action"]
        if action is None:
            raise WorkflowStateError("Checkpoint has no selected action")
        if action.action is ActionType.CALL_TOOL:
            return "execute_tool"
        if action.action is ActionType.FINISH:
            return "generate_final_answer"
        return None
    if node_name == "execute_tool":
        return "evaluate_result"
    if node_name == "evaluate_result":
        return "select_action"
    if node_name == "generate_final_answer":
        return "validate_answer"
    if node_name == "validate_answer":
        return None
    raise WorkflowStateError(f"Unknown checkpoint node: {node_name}")


def _ensure_node_can_be_repeated(
    node_name: str, state: WorkflowState, tool_registry: ToolRegistry
) -> None:
    if node_name != "execute_tool":
        return
    action = state["selected_action"]
    if action is None or action.action is not ActionType.CALL_TOOL:
        raise WorkflowStateError("Incomplete tool step has no selected tool")
    try:
        tool = tool_registry.get(action.tool_name)
    except ToolNotFoundError as error:
        raise WorkflowUnsafeResumeError(
            "Cannot resume an incomplete call to an unavailable tool"
        ) from error
    if not tool.idempotent:
        raise WorkflowUnsafeResumeError(
            "Cannot repeat an incomplete non-idempotent tool call"
        )


def _list(value: object) -> list[object]:
    if not isinstance(value, list):
        raise WorkflowStateError("Checkpoint field must be a list")
    return value


def _message(value: object) -> LLMMessage:
    if not isinstance(value, dict):
        raise WorkflowStateError("Checkpoint message must be an object")
    role = value.get("role")
    content = value.get("content")
    if not isinstance(role, str) or not isinstance(content, str):
        raise WorkflowStateError("Checkpoint message is invalid")
    return LLMMessage(role=MessageRole(role), content=content)
