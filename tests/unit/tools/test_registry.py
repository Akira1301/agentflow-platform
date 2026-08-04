import asyncio
import logging
from typing import Any

import pytest
from pydantic import BaseModel

from agentflow.tools.domain import ToolCallStatus
from agentflow.tools.exceptions import (
    ToolAlreadyRegisteredError,
    ToolCircuitOpenError,
    ToolExecutionError,
    ToolInputValidationError,
    ToolNotFoundError,
    ToolOutputValidationError,
    ToolRetryExhaustedError,
    ToolTimeoutError,
    ToolTransientError,
)
from agentflow.tools.persistence import InMemoryToolCallRecorder
from agentflow.tools.registry import ToolRegistry


class ExampleInput(BaseModel):
    value: int
    api_key: str = ""


class ExampleOutput(BaseModel):
    value: int
    token: str = ""
    message: str = ""


class ExampleTool:
    name = "example"
    description = "Example tool"
    input_schema = ExampleInput
    output_schema = ExampleOutput
    timeout_seconds = 1.0
    idempotent = True
    sensitive_fields = frozenset({"custom_secret"})

    def __init__(self, outcomes: list[Any] | None = None) -> None:
        self.outcomes = outcomes or []
        self.calls = 0

    async def execute(self, parameters: ExampleInput) -> Any:
        self.calls += 1
        if self.outcomes:
            outcome = self.outcomes.pop(0)
            if isinstance(outcome, Exception):
                raise outcome
            return outcome
        return ExampleOutput(value=parameters.value, token="result-token")


async def test_register_get_list_and_duplicate() -> None:
    registry = ToolRegistry()
    tool = ExampleTool()
    registry.register(tool)

    assert registry.get("example") is tool
    assert registry.list() == (tool,)
    with pytest.raises(ToolAlreadyRegisteredError):
        registry.register(tool)
    with pytest.raises(ToolNotFoundError):
        registry.get("missing")


async def test_validates_input_and_output() -> None:
    registry = ToolRegistry(max_retries=0)
    registry.register(ExampleTool())

    with pytest.raises(ToolInputValidationError):
        await registry.execute("example", {"value": "not-an-int"})

    broken = ExampleTool(outcomes=[{"unexpected": True}])
    recorder = InMemoryToolCallRecorder()
    other_registry = ToolRegistry(recorder=recorder, max_retries=0)
    other_registry.register(broken)
    with pytest.raises(ToolOutputValidationError):
        await other_registry.execute("example", {"value": 1})

    call = next(iter(recorder.calls.values()))
    assert call.attempt_count == 1


async def test_validation_secret_is_not_persisted_in_error() -> None:
    recorder = InMemoryToolCallRecorder()
    registry = ToolRegistry(recorder=recorder, max_retries=0)
    registry.register(ExampleTool())

    with pytest.raises(ToolInputValidationError):
        await registry.execute("example", {"value": "secret-value-that-is-not-an-int"})

    call = next(iter(recorder.calls.values()))
    assert "secret-value" not in (call.error or "")


async def test_retries_transient_error_for_idempotent_tool() -> None:
    tool = ExampleTool(
        outcomes=[ToolTransientError("temporary"), ExampleOutput(value=7)]
    )
    recorder = InMemoryToolCallRecorder()
    registry = ToolRegistry(
        recorder=recorder, max_retries=2, retry_base_delay_seconds=0
    )
    registry.register(tool)

    output = await registry.execute("example", {"value": 7})

    assert output.value == 7
    assert tool.calls == 2
    call = next(iter(recorder.calls.values()))
    assert call.status is ToolCallStatus.COMPLETED
    assert call.attempt_count == 2


async def test_does_not_retry_non_idempotent_tool() -> None:
    tool = ExampleTool(outcomes=[ToolTransientError("temporary")])
    tool.idempotent = False
    registry = ToolRegistry(max_retries=3, retry_base_delay_seconds=0)
    registry.register(tool)

    with pytest.raises(ToolTransientError):
        await registry.execute("example", {"value": 1})
    assert tool.calls == 1


async def test_circuit_breaker_opens_only_for_transient_tool_failures() -> None:
    transient = ExampleTool(outcomes=[ToolTransientError("offline")])
    registry = ToolRegistry(
        max_retries=0,
        circuit_breaker_failure_threshold=1,
        circuit_breaker_reset_timeout_seconds=60,
    )
    registry.register(transient)

    with pytest.raises(ToolTransientError):
        await registry.execute("example", {"value": 1})
    with pytest.raises(ToolCircuitOpenError):
        await registry.execute("example", {"value": 1})
    assert transient.calls == 1

    permanent = ExampleTool(
        outcomes=[ToolExecutionError("bad request"), ExampleOutput(value=2)]
    )
    other = ToolRegistry(
        max_retries=0,
        circuit_breaker_failure_threshold=1,
        circuit_breaker_reset_timeout_seconds=60,
    )
    other.register(permanent)
    with pytest.raises(ToolExecutionError):
        await other.execute("example", {"value": 2})
    assert (await other.execute("example", {"value": 2})).value == 2


async def test_reports_timeout_and_retry_exhaustion() -> None:
    class SlowTool(ExampleTool):
        timeout_seconds = 0.001

        async def execute(self, parameters: ExampleInput) -> ExampleOutput:
            self.calls += 1
            await asyncio.sleep(0.05)
            return ExampleOutput(value=parameters.value)

    no_retry = ToolRegistry(max_retries=0)
    no_retry.register(SlowTool())
    with pytest.raises(ToolTimeoutError):
        await no_retry.execute("example", {"value": 1})

    retry = ToolRegistry(max_retries=1, retry_base_delay_seconds=0)
    retry.register(SlowTool())
    with pytest.raises(ToolRetryExhaustedError):
        await retry.execute("example", {"value": 1})


async def test_masks_sensitive_fields_in_logs_and_persistence(
    caplog: pytest.LogCaptureFixture,
) -> None:
    recorder = InMemoryToolCallRecorder()
    registry = ToolRegistry(recorder=recorder, max_retries=0)
    registry.register(
        ExampleTool(
            outcomes=[
                ExampleOutput(
                    value=1,
                    token="result-token",
                    message="secret-in-unstructured-output",
                )
            ]
        )
    )

    with caplog.at_level(logging.INFO):
        await registry.execute(
            "example", {"value": 1, "api_key": "input-secret-in-free-text"}
        )

    call = next(iter(recorder.calls.values()))
    assert call.input["api_key"] == "***"
    assert call.output == {
        "value": 1,
        "token": "***",
        "message": "secret-in-unstructured-output",
    }
    tool_records = [
        record.tool_data for record in caplog.records if hasattr(record, "tool_data")
    ]
    assert tool_records
    assert "input-secret-in-free-text" not in repr(tool_records)
    assert "result-token" not in repr(tool_records)
    assert "secret-in-unstructured-output" not in repr(tool_records)
    assert all("input" not in item for item in tool_records)
    assert all("output" not in item for item in tool_records)
