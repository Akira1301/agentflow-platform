import asyncio
from dataclasses import fields, is_dataclass
from enum import Enum
from typing import Any, cast
from uuid import UUID

from langgraph.graph import END, START, StateGraph
from pydantic import BaseModel

from agentflow.core.reliability import RetryPolicy
from agentflow.llm.provider import LLMProvider
from agentflow.observability.tracing import tracer
from agentflow.tools.registry import ToolRegistry
from agentflow.workflows.errors import (
    WorkflowCancelledError,
    WorkflowMaxStepsExceededError,
    WorkflowNodeTimedOutError,
)
from agentflow.workflows.nodes import (
    EvaluateResultNode,
    ExecuteToolNode,
    GenerateFinalAnswerNode,
    LoadContextNode,
    NodeResult,
    PlanNode,
    SelectActionNode,
    ValidateAnswerNode,
    WorkflowNode,
)
from agentflow.workflows.persistence import WorkflowPersistence
from agentflow.workflows.schemas import ActionType
from agentflow.workflows.state import WorkflowState


class PersistedWorkflowNode:
    def __init__(
        self,
        *,
        node_name: str,
        node: WorkflowNode,
        persistence: WorkflowPersistence,
        timeout_seconds: float = 30,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self._node_name = node_name
        self._node = node
        self._persistence = persistence
        self._timeout_seconds = timeout_seconds
        self._retry_policy = retry_policy or RetryPolicy(0, 0, 0, 0)

    async def __call__(self, state: WorkflowState) -> NodeResult:
        with tracer(__name__).start_as_current_span("workflow.graph_node") as span:
            span.set_attribute("workflow.node.name", self._node_name)
            return await self._execute(state)

    async def _execute(self, state: WorkflowState) -> NodeResult:
        if await self._persistence.is_cancelled(state["run_id"]):
            raise WorkflowCancelledError("Run was cancelled")
        if state["current_step"] >= state["max_steps"]:
            raise WorkflowMaxStepsExceededError(
                f"Run reached max_steps before node {self._node_name}"
            )

        step = await self._persistence.start_step(
            run_id=state["run_id"],
            node_name=self._node_name,
            input=_json_object(state),
        )
        try:
            result = await self._retry_policy.execute(lambda: self._call_node(state))
            await self._persistence.complete_step(step, output=_json_object(result))
        except asyncio.CancelledError:
            cleanup = asyncio.create_task(
                self._persistence.fail_step(
                    step, error=f"Node {self._node_name} was cancelled"
                )
            )
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
            raise
        except Exception as exc:
            await self._persistence.fail_step(
                step, error=f"Node execution failed ({type(exc).__name__})"
            )
            raise
        return {**result, "current_step": step.sequence_number}

    async def _call_node(self, state: WorkflowState) -> NodeResult:
        try:
            async with asyncio.timeout(self._timeout_seconds):
                return await self._node(state)
        except TimeoutError as error:
            raise WorkflowNodeTimedOutError(
                f"Workflow node {self._node_name} timed out"
            ) from error


def build_workflow(
    *,
    llm_provider: LLMProvider,
    persistence: WorkflowPersistence,
    model: str,
    temperature: float,
    tool_registry: ToolRegistry,
    tool_result_max_chars: int,
    entry_node: str,
    node_timeout_seconds: float,
    node_retry_policy: RetryPolicy,
) -> Any:
    builder = StateGraph(WorkflowState)
    nodes: list[tuple[str, WorkflowNode]] = [
        ("load_context", LoadContextNode(tool_registry)),
        (
            "plan",
            PlanNode(llm_provider, model=model, temperature=temperature),
        ),
        (
            "select_action",
            SelectActionNode(llm_provider, model=model, temperature=temperature),
        ),
        (
            "execute_tool",
            ExecuteToolNode(tool_registry, result_max_chars=tool_result_max_chars),
        ),
        ("evaluate_result", EvaluateResultNode()),
        (
            "generate_final_answer",
            GenerateFinalAnswerNode(llm_provider, model=model, temperature=temperature),
        ),
        ("validate_answer", ValidateAnswerNode()),
    ]
    for name, node in nodes:
        retry_policy = (
            node_retry_policy
            if name in {"plan", "select_action", "generate_final_answer"}
            else RetryPolicy(0, 0, 0, 0)
        )
        persisted_node = PersistedWorkflowNode(
            node_name=name,
            node=node,
            persistence=persistence,
            timeout_seconds=node_timeout_seconds,
            retry_policy=retry_policy,
        )
        builder.add_node(name, persisted_node)

    if entry_node not in {name for name, _ in nodes}:
        raise ValueError(f"Unknown workflow entry node: {entry_node}")
    builder.add_edge(START, entry_node)
    builder.add_edge("load_context", "plan")
    builder.add_edge("plan", "select_action")
    builder.add_conditional_edges(
        "select_action",
        _route_action,
        {
            "execute_tool": "execute_tool",
            "generate_final_answer": "generate_final_answer",
            "end": END,
        },
    )
    builder.add_edge("execute_tool", "evaluate_result")
    builder.add_edge("evaluate_result", "select_action")
    builder.add_edge("generate_final_answer", "validate_answer")
    builder.add_edge("validate_answer", END)
    return builder.compile()


def _route_action(state: WorkflowState) -> str:
    action = state["selected_action"]
    if action is None:
        raise ValueError("Workflow action was not selected")
    if action.action is ActionType.CALL_TOOL:
        return "execute_tool"
    if action.action is ActionType.FINISH:
        return "generate_final_answer"
    return "end"


def _json_value(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Enum):
        return value.value
    if is_dataclass(value) and not isinstance(value, type):
        return {
            field.name: _json_value(getattr(value, field.name))
            for field in fields(value)
        }
    if isinstance(value, dict):
        return {str(key): _json_value(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_value(item) for item in value]
    return value


def _json_object(value: Any) -> dict[str, object]:
    serialized = _json_value(value)
    if not isinstance(serialized, dict):
        raise TypeError("Workflow step data must be an object")
    return cast(dict[str, object], serialized)
