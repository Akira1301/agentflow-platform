from uuid import uuid4

import pytest

from agentflow.runs.domain.entities import Run, RunStatus, RunStep, RunStepStatus
from agentflow.runs.domain.errors import (
    RunStatusTransitionError,
    RunStepStatusTransitionError,
    RunValidationError,
)


def make_run(max_steps: int = 5) -> Run:
    return Run.create(
        agent_id=uuid4(), input={"question": "Hello"}, max_steps=max_steps
    )


def test_new_run_is_queued() -> None:
    run = make_run()

    assert run.status is RunStatus.QUEUED
    assert run.current_step == 0
    assert run.version == 1
    assert run.started_at is None
    assert run.finished_at is None


def test_run_running_waiting_resume_and_complete_transitions() -> None:
    run = make_run()

    run.start()
    run.advance_step()
    run.wait_for_tool()
    run.resume()
    run.wait_for_user()
    run.resume()
    run.complete({"answer": "done"})

    assert run.status is RunStatus.COMPLETED
    assert run.current_step == 1
    assert run.result == {"answer": "done"}
    assert run.started_at is not None
    assert run.finished_at is not None


@pytest.mark.parametrize("terminal_action", ["complete", "fail", "cancel", "time_out"])
def test_terminal_run_cannot_transition(terminal_action: str) -> None:
    run = make_run()
    if terminal_action == "complete":
        run.start()
        run.complete({})
    elif terminal_action == "fail":
        run.fail("failed")
    else:
        getattr(run, terminal_action)()

    with pytest.raises(RunStatusTransitionError):
        run.cancel()


def test_run_cannot_exceed_max_steps() -> None:
    run = make_run(max_steps=1)
    run.start()
    run.advance_step()

    with pytest.raises(RunStatusTransitionError):
        run.advance_step()


@pytest.mark.parametrize("max_steps", [0, 51])
def test_run_validates_max_steps(max_steps: int) -> None:
    with pytest.raises(RunValidationError):
        make_run(max_steps=max_steps)


def test_run_step_lifecycle() -> None:
    step = RunStep.create(
        run_id=uuid4(),
        sequence_number=1,
        node_name=" llm ",
        input={"prompt": "hello"},
        idempotency_key=" run-1-step-1 ",
    )

    assert step.status is RunStepStatus.PENDING
    assert step.node_name == "llm"
    assert step.idempotency_key == "run-1-step-1"

    step.start()
    step.complete({"text": "hello"})

    assert step.status is RunStepStatus.COMPLETED
    assert step.output == {"text": "hello"}
    assert step.started_at is not None
    assert step.finished_at is not None


def test_run_step_rejects_invalid_transition() -> None:
    step = RunStep.create(
        run_id=uuid4(),
        sequence_number=1,
        node_name="llm",
        input={},
        idempotency_key="key",
    )

    with pytest.raises(RunStepStatusTransitionError):
        step.complete({})
