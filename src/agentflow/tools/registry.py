import asyncio
import logging
import re
from time import perf_counter
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ValidationError

from agentflow.tools.contracts import Tool
from agentflow.tools.domain import ToolCall
from agentflow.tools.exceptions import (
    ToolAlreadyRegisteredError,
    ToolExecutionError,
    ToolInputValidationError,
    ToolNotFoundError,
    ToolOutputValidationError,
    ToolRegistrationError,
    ToolRetryExhaustedError,
    ToolTimeoutError,
    ToolTransientError,
)
from agentflow.tools.masking import DEFAULT_SENSITIVE_FIELDS, mask_sensitive_data
from agentflow.tools.persistence import InMemoryToolCallRecorder, ToolCallRecorder

_TOOL_NAME = re.compile(r"^[a-z][a-z0-9_]*$")


class ToolRegistry:
    def __init__(
        self,
        *,
        recorder: ToolCallRecorder | None = None,
        max_retries: int = 2,
        retry_base_delay_seconds: float = 0.1,
        logger: logging.Logger | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must not be negative")
        if retry_base_delay_seconds < 0:
            raise ValueError("retry_base_delay_seconds must not be negative")
        self._tools: dict[str, Tool[Any, Any]] = {}
        self._recorder = recorder or InMemoryToolCallRecorder()
        self._max_retries = max_retries
        self._retry_base_delay_seconds = retry_base_delay_seconds
        self._logger = logger or logging.getLogger(__name__)

    def register(self, tool: Tool[Any, Any]) -> None:
        if not _TOOL_NAME.fullmatch(tool.name):
            raise ToolRegistrationError(
                "Tool name must use lower-case letters, digits and underscores"
            )
        if not tool.description.strip():
            raise ToolRegistrationError("Tool description must not be blank")
        if tool.timeout_seconds <= 0:
            raise ToolRegistrationError("Tool timeout must be greater than zero")
        if tool.name in self._tools:
            raise ToolAlreadyRegisteredError(
                f"Tool '{tool.name}' is already registered"
            )
        self._tools[tool.name] = tool

    def get(self, name: str) -> Tool[Any, Any]:
        try:
            return self._tools[name]
        except KeyError as error:
            raise ToolNotFoundError(f"Tool '{name}' is not registered") from error

    def list(self) -> tuple[Tool[Any, Any], ...]:
        return tuple(self._tools[name] for name in sorted(self._tools))

    async def execute(
        self,
        name: str,
        parameters: dict[str, Any],
        *,
        run_id: UUID | None = None,
    ) -> BaseModel:
        tool = self.get(name)
        sensitive_fields = DEFAULT_SENSITIVE_FIELDS | tool.sensitive_fields
        persisted_input = mask_sensitive_data(parameters, sensitive_fields)
        call = ToolCall.start(tool_name=name, input=persisted_input, run_id=run_id)
        started_at = perf_counter()
        await self._recorder.start(call)
        self._logger.info(
            "Tool execution started",
            extra={"tool_data": {"tool_name": name, "input": persisted_input}},
        )

        attempt_count = 0
        try:
            validated_input = self._validate_input(tool, parameters)
            output, attempt_count = await self._execute_with_retry(
                tool, validated_input
            )
            validated_output = self._validate_output(tool, output)
        except Exception as error:
            duration_ms = round((perf_counter() - started_at) * 1000)
            attempt_count = max(attempt_count, getattr(error, "attempt_count", 0))
            call.fail(
                error=str(error),
                attempt_count=attempt_count,
                duration_ms=duration_ms,
                timed_out=isinstance(error, ToolTimeoutError)
                or (
                    isinstance(error, ToolRetryExhaustedError)
                    and isinstance(error.__cause__, ToolTimeoutError)
                ),
            )
            await self._recorder.finish(call)
            self._logger.warning(
                "Tool execution failed",
                extra={
                    "tool_data": {
                        "tool_name": name,
                        "error_type": type(error).__name__,
                        "attempt_count": attempt_count,
                    }
                },
            )
            raise

        duration_ms = round((perf_counter() - started_at) * 1000)
        serialized_output = validated_output.model_dump(mode="json")
        call.complete(
            output=mask_sensitive_data(serialized_output, sensitive_fields),
            attempt_count=attempt_count,
            duration_ms=duration_ms,
        )
        await self._recorder.finish(call)
        self._logger.info(
            "Tool execution completed",
            extra={
                "tool_data": {
                    "tool_name": name,
                    "output": mask_sensitive_data(serialized_output, sensitive_fields),
                    "attempt_count": attempt_count,
                    "duration_ms": duration_ms,
                }
            },
        )
        return validated_output

    @staticmethod
    def _validate_input(tool: Tool[Any, Any], parameters: dict[str, Any]) -> BaseModel:
        try:
            return tool.input_schema.model_validate(parameters)
        except ValidationError as error:
            raise ToolInputValidationError(
                f"Invalid input for tool '{tool.name}': {error}"
            ) from error

    @staticmethod
    def _validate_output(tool: Tool[Any, Any], output: Any) -> BaseModel:
        try:
            return tool.output_schema.model_validate(output)
        except ValidationError as error:
            raise ToolOutputValidationError(
                f"Invalid output from tool '{tool.name}': {error}"
            ) from error

    async def _execute_with_retry(
        self, tool: Tool[Any, Any], parameters: BaseModel
    ) -> tuple[Any, int]:
        max_attempts = 1 + (self._max_retries if tool.idempotent else 0)
        last_error: ToolTransientError | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                async with asyncio.timeout(tool.timeout_seconds):
                    return await tool.execute(parameters), attempt
            except TimeoutError as error:
                last_error = ToolTimeoutError(
                    f"Tool '{tool.name}' timed out after {tool.timeout_seconds} seconds"
                )
                last_error.__cause__ = error
            except ToolTransientError as error:
                last_error = error
            except ToolExecutionError as error:
                error.attempt_count = attempt
                raise
            except Exception as error:
                execution_error = ToolExecutionError(
                    f"Tool '{tool.name}' execution failed"
                )
                execution_error.__cause__ = error
                execution_error.attempt_count = attempt
                raise execution_error from error

            if attempt < max_attempts:
                await asyncio.sleep(
                    self._retry_base_delay_seconds * (2 ** (attempt - 1))
                )

        assert last_error is not None
        last_error.attempt_count = max_attempts
        if max_attempts == 1:
            raise last_error
        exhausted = ToolRetryExhaustedError(
            f"Tool '{tool.name}' failed after {max_attempts} attempts"
        )
        exhausted.attempt_count = max_attempts
        raise exhausted from last_error
