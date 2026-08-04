from time import perf_counter

from opentelemetry.trace import Status, StatusCode

from agentflow.analytics.context import analytics_context
from agentflow.analytics.events import LLMCallEvent
from agentflow.analytics.ports import AnalyticsEventSink
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    StructuredModel,
)
from agentflow.llm.provider import LLMProvider
from agentflow.observability.metrics import (
    LLM_CALL_DURATION,
    LLM_CALL_ERRORS,
    TOKEN_USAGE,
)
from agentflow.observability.tracing import tracer


class InstrumentedLLMProvider:
    def __init__(
        self,
        provider: LLMProvider,
        *,
        sink: AnalyticsEventSink | None = None,
        provider_name: str,
        default_model: str,
        input_cost_per_million_tokens: float = 0,
        output_cost_per_million_tokens: float = 0,
    ) -> None:
        self._provider = provider
        self._sink = sink
        self._provider_name = provider_name
        self._default_model = default_model
        self._input_cost = input_cost_per_million_tokens
        self._output_cost = output_cost_per_million_tokens

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        started_at = perf_counter()
        model = request.model or self._default_model
        with tracer(__name__).start_as_current_span("llm.call") as span:
            span.set_attribute("gen_ai.provider.name", self._provider_name)
            span.set_attribute("gen_ai.request.model", model)
            try:
                response = await self._provider.complete(request)
            except Exception as error:
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                await self._publish_failure(request, started_at, error)
                raise
            await self._publish_success(response)
            return response

    async def structured_completion(
        self, request: StructuredCompletionRequest[StructuredModel]
    ) -> StructuredCompletionResponse[StructuredModel]:
        started_at = perf_counter()
        model = request.completion.model or self._default_model
        with tracer(__name__).start_as_current_span("llm.call") as span:
            span.set_attribute("gen_ai.provider.name", self._provider_name)
            span.set_attribute("gen_ai.request.model", model)
            span.set_attribute("gen_ai.response.format", "structured")
            try:
                response = await self._provider.structured_completion(request)
            except Exception as error:
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                await self._publish_failure(request.completion, started_at, error)
                raise
            await self._publish_success(response.raw_response)
            return response

    async def close(self) -> None:
        await self._provider.close()

    async def _publish_success(self, response: CompletionResponse) -> None:
        usage = response.usage
        LLM_CALL_DURATION.labels(
            self._provider_name, response.model, "completed"
        ).observe(response.duration_ms / 1000)
        TOKEN_USAGE.labels(self._provider_name, response.model, "prompt").inc(
            usage.prompt_tokens
        )
        TOKEN_USAGE.labels(self._provider_name, response.model, "completion").inc(
            usage.completion_tokens
        )
        context = analytics_context.get()
        if context is None or self._sink is None:
            return
        await self._sink.publish(
            LLMCallEvent(
                run_id=context.run_id,
                agent_id=context.agent_id,
                provider=self._provider_name,
                model=response.model,
                prompt_tokens=usage.prompt_tokens,
                completion_tokens=usage.completion_tokens,
                duration_ms=response.duration_ms,
                estimated_cost=(
                    usage.prompt_tokens * self._input_cost
                    + usage.completion_tokens * self._output_cost
                )
                / 1_000_000,
                status="completed",
            )
        )

    async def _publish_failure(
        self, request: CompletionRequest, started_at: float, error: Exception
    ) -> None:
        context = analytics_context.get()
        model = request.model or self._default_model
        duration_seconds = perf_counter() - started_at
        error_type = type(error).__name__
        LLM_CALL_DURATION.labels(self._provider_name, model, "failed").observe(
            duration_seconds
        )
        LLM_CALL_ERRORS.labels(self._provider_name, error_type).inc()
        if context is None or self._sink is None:
            return
        await self._sink.publish(
            LLMCallEvent(
                run_id=context.run_id,
                agent_id=context.agent_id,
                provider=self._provider_name,
                model=model,
                duration_ms=duration_seconds * 1000,
                status="failed",
                error_type=error_type,
            )
        )
