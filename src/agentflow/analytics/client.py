import json
import re
from collections import defaultdict
from collections.abc import Sequence
from typing import Any

import httpx

from agentflow.analytics.errors import AnalyticsStoreError
from agentflow.analytics.events import (
    AnalyticsEvent,
    LLMCallEvent,
    RunAnalyticsEvent,
    ToolCallEvent,
    WorkflowStepCompletedEvent,
)

_IDENTIFIER = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*$")


class ClickHouseAnalyticsStore:
    def __init__(
        self,
        *,
        url: str,
        database: str,
        username: str = "default",
        password: str = "",
        timeout_seconds: float = 10,
    ) -> None:
        if not _IDENTIFIER.fullmatch(database):
            raise ValueError("Invalid ClickHouse database name")
        self._database = database
        self._client = httpx.AsyncClient(
            base_url=url.rstrip("/"),
            auth=(username, password),
            timeout=timeout_seconds,
        )

    async def initialize(self) -> None:
        await self._command(f"CREATE DATABASE IF NOT EXISTS {self._database}", db=False)
        for statement in _table_statements(self._database):
            await self._command(statement)

    async def insert(self, events: Sequence[AnalyticsEvent]) -> None:
        grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
        for event in events:
            table, row = _event_row(event)
            grouped[table].append(row)
        for table, rows in grouped.items():
            body = "\n".join(json.dumps(row, separators=(",", ":")) for row in rows)
            await self._request(
                params={
                    "database": self._database,
                    "query": f"INSERT INTO {table} FORMAT JSONEachRow",
                    "date_time_input_format": "best_effort",
                },
                content=body,
            )

    async def overview(self) -> dict[str, float | int]:
        rows = await self._query(
            """
            SELECT
              count() AS total_runs,
              countIf(status = 'completed') AS successful_runs,
              if(count() = 0, 0,
                countIf(status = 'completed') / count()) AS success_rate,
              if(count() = 0, 0, avg(duration_ms)) AS average_duration_ms,
              if(count() = 0, 0, quantileExact(0.95)(duration_ms)) AS p95_duration_ms,
              if(count() = 0, 0, avg(step_count)) AS average_steps
            FROM run_events FINAL
            """
        )
        return rows[0] if rows else _empty_overview()

    async def token_usage_by_model(self) -> list[dict[str, object]]:
        return await self._query(
            """
            SELECT model, prompt_tokens, completion_tokens,
              prompt_tokens + completion_tokens AS total_tokens,
              estimated_cost, call_count
            FROM (
              SELECT model,
                sum(prompt_tokens) AS prompt_tokens,
                sum(completion_tokens) AS completion_tokens,
                sum(estimated_cost) AS estimated_cost,
                count() AS call_count
              FROM llm_calls FINAL
              GROUP BY model
            ) ORDER BY model
            """
        )

    async def tool_error_rates(self) -> list[dict[str, object]]:
        return await self._query(
            """
            SELECT tool_name,
              count() AS call_count,
              countIf(status != 'completed') AS error_count,
              if(count() = 0, 0, countIf(status != 'completed') / count()) AS error_rate
            FROM tool_calls FINAL
            GROUP BY tool_name ORDER BY tool_name
            """
        )

    async def close(self) -> None:
        await self._client.aclose()

    async def _command(self, query: str, *, db: bool = True) -> None:
        params = {"query": query}
        if db:
            params["database"] = self._database
        await self._request(params=params)

    async def _query(self, query: str) -> list[dict[str, Any]]:
        response = await self._request(
            params={
                "database": self._database,
                "query": f"{query.strip()} FORMAT JSON",
                "output_format_json_quote_64bit_integers": "0",
            }
        )
        return response.json().get("data", [])

    async def _request(
        self, *, params: dict[str, str], content: str | None = None
    ) -> httpx.Response:
        try:
            response = await self._client.post("/", params=params, content=content)
            response.raise_for_status()
            return response
        except httpx.HTTPStatusError as error:
            detail = error.response.text[:1000].strip()
            raise AnalyticsStoreError(f"ClickHouse request failed: {detail}") from error
        except (httpx.HTTPError, ValueError) as error:
            raise AnalyticsStoreError("ClickHouse request failed") from error


def _event_row(event: AnalyticsEvent) -> tuple[str, dict[str, Any]]:
    row = event.model_dump(mode="json")
    row.pop("event_type", None)
    if isinstance(event, LLMCallEvent):
        return "llm_calls", row
    if isinstance(event, ToolCallEvent):
        return "tool_calls", row
    if isinstance(event, RunAnalyticsEvent):
        return "run_events", row
    if isinstance(event, WorkflowStepCompletedEvent):
        return "workflow_step_events", row
    raise TypeError(f"Unsupported analytics event: {type(event).__name__}")


def _table_statements(database: str) -> tuple[str, ...]:
    common = "ENGINE = ReplacingMergeTree(created_at) ORDER BY event_id"
    return (
        f"""CREATE TABLE IF NOT EXISTS {database}.llm_calls (
          event_id UUID, run_id UUID, agent_id UUID, provider LowCardinality(String),
          model LowCardinality(String), prompt_tokens UInt64, completion_tokens UInt64,
          duration_ms Float64, estimated_cost Float64, status LowCardinality(String),
          error_type Nullable(String), created_at DateTime64(3, 'UTC')
        ) {common}""",
        f"""CREATE TABLE IF NOT EXISTS {database}.tool_calls (
          event_id UUID, run_id UUID, agent_id UUID, tool_name LowCardinality(String),
          duration_ms Float64, status LowCardinality(String), retry_count UInt32,
          error_type Nullable(String), created_at DateTime64(3, 'UTC')
        ) {common}""",
        f"""CREATE TABLE IF NOT EXISTS {database}.run_events (
          event_id UUID, run_id UUID, agent_id UUID, status LowCardinality(String),
          duration_ms Float64, step_count UInt32,
          created_at DateTime64(3, 'UTC')
        ) {common}""",
        f"""CREATE TABLE IF NOT EXISTS {database}.workflow_step_events (
          event_id UUID, run_id UUID, agent_id UUID, node_name LowCardinality(String),
          sequence_number UInt32, duration_ms Float64,
          created_at DateTime64(3, 'UTC')
        ) {common}""",
    )


def _empty_overview() -> dict[str, float | int]:
    return {
        "total_runs": 0,
        "successful_runs": 0,
        "success_rate": 0.0,
        "average_duration_ms": 0.0,
        "p95_duration_ms": 0.0,
        "average_steps": 0.0,
    }
