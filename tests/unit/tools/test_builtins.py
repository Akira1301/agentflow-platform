from datetime import UTC, datetime, timedelta

import pytest

from agentflow.tools.builtins import (
    CalculatorInput,
    CalculatorTool,
    InMemoryLogSearchBackend,
    InMemoryMetricsBackend,
    LogEntry,
    MetricPoint,
    QueryMetricsInput,
    QueryMetricsTool,
    SearchLogsInput,
    SearchLogsTool,
    register_builtin_tools,
)
from agentflow.tools.exceptions import ToolExecutionError
from agentflow.tools.registry import ToolRegistry


async def test_calculator_evaluates_safe_arithmetic() -> None:
    tool = CalculatorTool()

    result = await tool.execute(CalculatorInput(expression="(2 + 3) * 4 - 2 ** 3"))

    assert result.result == 12


@pytest.mark.parametrize("expression", ["__import__('os')", "2 ** 101", "1 / 0"])
async def test_calculator_rejects_unsafe_or_invalid_expression(expression: str) -> None:
    with pytest.raises(ToolExecutionError):
        await CalculatorTool().execute(CalculatorInput(expression=expression))


async def test_search_logs_filters_by_query_level_and_limit() -> None:
    now = datetime.now(UTC)
    backend = InMemoryLogSearchBackend(
        [
            LogEntry(timestamp=now, level="INFO", message="Run started"),
            LogEntry(timestamp=now, level="ERROR", message="Run failed"),
            LogEntry(timestamp=now, level="ERROR", message="Database failed"),
        ]
    )
    tool = SearchLogsTool(backend)

    result = await tool.execute(SearchLogsInput(query="run", level="error", limit=1))

    assert [entry.message for entry in result.entries] == ["Run failed"]


async def test_query_metrics_filters_period_and_labels() -> None:
    now = datetime.now(UTC)
    backend = InMemoryMetricsBackend(
        {
            "request_latency": [
                MetricPoint(
                    timestamp=now - timedelta(minutes=2),
                    value=12,
                    labels={"env": "dev"},
                ),
                MetricPoint(timestamp=now, value=20, labels={"env": "prod"}),
                MetricPoint(
                    timestamp=now + timedelta(minutes=2),
                    value=25,
                    labels={"env": "prod"},
                ),
            ]
        }
    )
    tool = QueryMetricsTool(backend)

    result = await tool.execute(
        QueryMetricsInput(
            metric="request_latency",
            start_at=now - timedelta(minutes=1),
            end_at=now + timedelta(minutes=1),
            labels={"env": "prod"},
        )
    )

    assert [point.value for point in result.points] == [20]


async def test_registers_all_builtin_tools() -> None:
    registry = ToolRegistry()

    register_builtin_tools(registry)

    assert [tool.name for tool in registry.list()] == [
        "calculator",
        "query_metrics",
        "search_logs",
    ]
