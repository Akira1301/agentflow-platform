from uuid import uuid4

from agentflow.analytics.context import (
    AnalyticsContext,
    analytics_context,
    set_analytics_context,
)
from agentflow.analytics.events import LLMCallEvent
from agentflow.analytics.llm import InstrumentedLLMProvider
from agentflow.llm.mock import MockLLMProvider
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    LLMMessage,
    MessageRole,
    TokenUsage,
)


class SinkStub:
    def __init__(self) -> None:
        self.events: list[LLMCallEvent] = []

    async def publish(self, event) -> None:
        self.events.append(event)


async def test_llm_analytics_contains_usage_duration_and_cost() -> None:
    response = CompletionResponse(
        content="ok",
        model="model-a",
        finish_reason="stop",
        usage=TokenUsage(
            prompt_tokens=100,
            completion_tokens=50,
            total_tokens=150,
        ),
        duration_ms=12.5,
    )
    sink = SinkStub()
    provider = InstrumentedLLMProvider(
        MockLLMProvider([response]),
        sink=sink,
        provider_name="mock",
        default_model="model-a",
        input_cost_per_million_tokens=2,
        output_cost_per_million_tokens=4,
    )
    token = set_analytics_context(AnalyticsContext(run_id=uuid4(), agent_id=uuid4()))
    try:
        await provider.complete(
            CompletionRequest(
                messages=(LLMMessage(role=MessageRole.USER, content="hello"),)
            )
        )
    finally:
        analytics_context.reset(token)

    event = sink.events[0]
    assert event.prompt_tokens == 100
    assert event.completion_tokens == 50
    assert event.duration_ms == 12.5
    assert event.estimated_cost == 0.0004
