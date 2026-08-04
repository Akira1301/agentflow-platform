from copy import deepcopy
from uuid import UUID, uuid4

import pytest

from agentflow.runs.domain.entities import RunStatus, RunStep
from agentflow.workflows.errors import (
    WorkflowCancelledError,
    WorkflowMaxStepsExceededError,
)
from agentflow.workflows.graph import PersistedWorkflowNode
from agentflow.workflows.persistence import WorkflowRunContext
from agentflow.workflows.state import WorkflowState


class PersistenceSpy:
    def __init__(self) -> None:
        self.steps: list[RunStep] = []
        self.cancelled = False

    async def start_step(
        self, *, run_id: UUID, node_name: str, input: dict[str, object]
    ) -> RunStep:
        step = RunStep.create(
            run_id=run_id,
            sequence_number=len(self.steps) + 1,
            node_name=node_name,
            input=input,
            idempotency_key=f"step-{len(self.steps) + 1}",
        )
        step.start()
        self.steps.append(step)
        return deepcopy(step)

    async def complete_step(self, step: RunStep, *, output: dict[str, object]) -> None:
        stored = self.steps[step.sequence_number - 1]
        stored.complete(output)

    async def fail_step(self, step: RunStep, *, error: str) -> None:
        self.steps[step.sequence_number - 1].fail(error)

    async def load_run_context(self, run_id: UUID) -> WorkflowRunContext:
        raise NotImplementedError

    async def load_steps(self, run_id: UUID) -> tuple[RunStep, ...]:
        return tuple(deepcopy(self.steps))

    async def is_cancelled(self, run_id: UUID) -> bool:
        return self.cancelled

    async def mark_running(
        self, run_id: UUID, *, correlation_id: UUID, causation_id: UUID | None
    ) -> None:
        raise NotImplementedError

    async def mark_completed(
        self,
        run_id: UUID,
        *,
        result: dict[str, object],
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        raise NotImplementedError

    async def mark_failed(
        self,
        run_id: UUID,
        *,
        error: str,
        correlation_id: UUID,
        causation_id: UUID | None,
    ) -> None:
        raise NotImplementedError

    async def mark_timed_out(
        self, run_id: UUID, *, correlation_id: UUID, causation_id: UUID | None
    ) -> None:
        raise NotImplementedError

    async def mark_waiting_for_user(
        self, run_id: UUID, *, correlation_id: UUID, causation_id: UUID | None
    ) -> None:
        raise NotImplementedError


def state(*, current_step: int = 0, max_steps: int = 4) -> WorkflowState:
    return WorkflowState(
        run_id=uuid4(),
        user_input={},
        system_prompt="prompt",
        messages=[],
        plan=None,
        current_step=current_step,
        max_steps=max_steps,
        final_answer=None,
        errors=[],
        status=RunStatus.RUNNING,
        allowed_tool_names=(),
        available_tools=[],
        selected_action=None,
        tool_result=None,
        tool_call_count=0,
        max_tool_calls=3,
        tokens_used=0,
        token_budget=1000,
    )


async def test_persisted_node_saves_successful_step() -> None:
    persistence = PersistenceSpy()

    async def node(_: WorkflowState) -> dict[str, object]:
        return {"messages": []}

    result = await PersistedWorkflowNode(
        node_name="test", node=node, persistence=persistence
    )(state())

    assert result["current_step"] == 1
    assert persistence.steps[0].status.value == "completed"


async def test_cancelled_run_stops_before_starting_next_node() -> None:
    persistence = PersistenceSpy()
    persistence.cancelled = True

    async def node(_: WorkflowState) -> dict[str, object]:
        raise AssertionError("cancelled node must not execute")

    with pytest.raises(WorkflowCancelledError):
        await PersistedWorkflowNode(
            node_name="test", node=node, persistence=persistence
        )(state())

    assert persistence.steps == []


async def test_persisted_node_saves_failed_step() -> None:
    persistence = PersistenceSpy()

    async def node(_: WorkflowState) -> dict[str, object]:
        raise RuntimeError("broken")

    with pytest.raises(RuntimeError):
        await PersistedWorkflowNode(
            node_name="test", node=node, persistence=persistence
        )(state())

    assert persistence.steps[0].status.value == "failed"
    assert persistence.steps[0].error == "Node execution failed (RuntimeError)"


async def test_persisted_node_checks_max_steps_before_start() -> None:
    persistence = PersistenceSpy()

    async def node(_: WorkflowState) -> dict[str, object]:
        return {}

    with pytest.raises(WorkflowMaxStepsExceededError):
        await PersistedWorkflowNode(
            node_name="test", node=node, persistence=persistence
        )(state(current_step=4, max_steps=4))

    assert persistence.steps == []
