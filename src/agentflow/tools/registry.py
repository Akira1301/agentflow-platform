import asyncio
import logging
import re
from time import perf_counter
from typing import Any
from uuid import UUID

from opentelemetry.trace import Status, StatusCode
from pydantic import BaseModel, ValidationError

from agentflow.analytics.context import analytics_context
from agentflow.analytics.events import ToolCallEvent
from agentflow.analytics.ports import AnalyticsEventSink
from agentflow.core.reliability import (
    AsyncCircuitBreaker,
    CircuitOpenError,
    FailureClass,
    RetryPolicy,
    classify_failure,
)
from agentflow.observability.metrics import (
    RETRIES,
    TOOL_CALL_DURATION,
    TOOL_CALL_ERRORS,
)
from agentflow.observability.tracing import tracer
from agentflow.tools.contracts import Tool
from agentflow.tools.domain import ToolCall
from agentflow.tools.exceptions import (
    ToolAlreadyRegisteredError,
    ToolCircuitOpenError,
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
        retry_jitter_ratio: float = 0.2,
        circuit_breaker_failure_threshold: int = 5,
        circuit_breaker_reset_timeout_seconds: float = 30,
        logger: logging.Logger | None = None,
        analytics_sink: AnalyticsEventSink | None = None,
    ) -> None:
        if max_retries < 0:
            raise ValueError("max_retries must not be negative")
        if retry_base_delay_seconds < 0:
            raise ValueError("retry_base_delay_seconds must not be negative")
        self._tools: dict[str, Tool[Any, Any]] = {}
        self._recorder = recorder or InMemoryToolCallRecorder()
        self._max_retries = max_retries
        self._retry_base_delay_seconds = retry_base_delay_seconds
        self._retry_policy = RetryPolicy(
            max_retries=max_retries,
            base_delay_seconds=retry_base_delay_seconds,
            max_delay_seconds=max(retry_base_delay_seconds, 30),
            jitter_ratio=retry_jitter_ratio,
        )
        self._circuit_breaker_failure_threshold = circuit_breaker_failure_threshold
        self._circuit_breaker_reset_timeout_seconds = (
            circuit_breaker_reset_timeout_seconds
        )
        self._breakers: dict[str, AsyncCircuitBreaker] = {}
        self._logger = logger or logging.getLogger(__name__)
        self._analytics_sink = analytics_sink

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
        self._breakers[tool.name] = AsyncCircuitBreaker(
            failure_threshold=self._circuit_breaker_failure_threshold,
            reset_timeout_seconds=self._circuit_breaker_reset_timeout_seconds,
        )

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
        with tracer(__name__).start_as_current_span("tool.call") as span:
            span.set_attribute("tool.name", name)
            try:
                return await self._execute(name, parameters, run_id=run_id)
            except Exception as error:
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                raise

    async def _execute(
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
            extra={
                "tool_data": {
                    "tool_name": name,
                    "input_fields": sorted(parameters),
                }
            },
        )

        attempt_count = 0
        try:
            validated_input = self._validate_input(tool, parameters)
            breaker = self._breakers[tool.name]
            try:
                await breaker.before_call()
            except CircuitOpenError as error:
                raise ToolCircuitOpenError(
                    f"Circuit breaker for tool '{tool.name}' is open"
                ) from error
            try:
                output, attempt_count = await self._execute_with_retry(
                    tool, validated_input
                )
            except Exception as error:
                await breaker.record_failure(
                    retryable=classify_failure(error) is FailureClass.RETRYABLE
                )
                raise
            await breaker.record_success()
            validated_output = self._validate_output(tool, output)
        except Exception as error:
            duration_ms = round((perf_counter() - started_at) * 1000)
            attempt_count = max(attempt_count, getattr(error, "attempt_count", 0))
            call.fail(
                error=f"Tool execution failed ({type(error).__name__})",
                attempt_count=attempt_count,
                duration_ms=duration_ms,
                timed_out=isinstance(error, ToolTimeoutError)
                or (
                    isinstance(error, ToolRetryExhaustedError)
                    and isinstance(error.__cause__, ToolTimeoutError)
                ),
            )
            await self._recorder.finish(call)
            await self._publish_analytics(call, error_type=type(error).__name__)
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
        await self._publish_analytics(call)
        self._logger.info(
            "Tool execution completed",
            extra={
                "tool_data": {
                    "tool_name": name,
                    "output_fields": sorted(serialized_output),
                    "output_size_bytes": len(
                        validated_output.model_dump_json().encode()
                    ),
                    "attempt_count": attempt_count,
                    "duration_ms": duration_ms,
                }
            },
        )
        return validated_output

    async def _publish_analytics(
        self, call: ToolCall, *, error_type: str | None = None
    ) -> None:
        TOOL_CALL_DURATION.labels(call.tool_name, call.status.value).observe(
            (call.duration_ms or 0) / 1000
        )
        if error_type is not None:
            TOOL_CALL_ERRORS.labels(call.tool_name, error_type).inc()
        context = analytics_context.get()
        if self._analytics_sink is None or context is None:
            return
        try:
            await self._analytics_sink.publish(
                ToolCallEvent(
                    event_id=call.id,
                    run_id=context.run_id,
                    agent_id=context.agent_id,
                    tool_name=call.tool_name,
                    duration_ms=call.duration_ms or 0,
                    status=call.status.value,
                    retry_count=max(0, call.attempt_count - 1),
                    error_type=error_type,
                    created_at=call.created_at,
                )
            )
        except Exception:
            self._logger.exception(
                "Tool analytics publication failed",
                extra={"tool_call_id": str(call.id)},
            )

    @staticmethod
    def _validate_input(tool: Tool[Any, Any], parameters: dict[str, Any]) -> BaseModel:
        try:
            return tool.input_schema.model_validate(parameters)
        except ValidationError as error:
            raise ToolInputValidationError(
                f"Invalid input for tool '{tool.name}' "
                f"({error.error_count()} validation error(s))"
            ) from error

    @staticmethod
    def _validate_output(tool: Tool[Any, Any], output: Any) -> BaseModel:
        try:
            return tool.output_schema.model_validate(output)
        except ValidationError as error:
            raise ToolOutputValidationError(
                f"Invalid output from tool '{tool.name}' "
                f"({error.error_count()} validation error(s))"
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
                RETRIES.labels(component="tool").inc()
                await asyncio.sleep(self._retry_policy.delay(attempt))

        assert last_error is not None
        last_error.attempt_count = max_attempts
        if max_attempts == 1:
            raise last_error
        exhausted = ToolRetryExhaustedError(
            f"Tool '{tool.name}' failed after {max_attempts} attempts"
        )
        exhausted.attempt_count = max_attempts
        raise exhausted from last_error
