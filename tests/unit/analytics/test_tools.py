from uuid import uuid4

from agentflow.analytics.context import (
    AnalyticsContext,
    analytics_context,
    set_analytics_context,
)
from agentflow.analytics.events import ToolCallEvent
from agentflow.tools.builtins import CalculatorTool
from agentflow.tools.registry import ToolRegistry


class SinkStub:
    def __init__(self) -> None:
        self.events: list[ToolCallEvent] = []

    async def publish(self, event) -> None:
        self.events.append(event)


async def test_tool_analytics_contains_duration_status_and_retry_count() -> None:
    sink = SinkStub()
    registry = ToolRegistry(analytics_sink=sink)
    registry.register(CalculatorTool())
    context = AnalyticsContext(run_id=uuid4(), agent_id=uuid4())
    token = set_analytics_context(context)
    try:
        await registry.execute(
            "calculator", {"expression": "2 + 2"}, run_id=context.run_id
        )
    finally:
        analytics_context.reset(token)

    event = sink.events[0]
    assert event.run_id == context.run_id
    assert event.tool_name == "calculator"
    assert event.status == "completed"
    assert event.duration_ms >= 0
    assert event.retry_count == 0
