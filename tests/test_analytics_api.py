from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agentflow.analytics.api.dependencies import get_analytics_service
from agentflow.analytics.service import AnalyticsService


class AnalyticsStoreStub:
    async def overview(self):
        return {
            "total_runs": 10,
            "successful_runs": 8,
            "success_rate": 0.8,
            "average_duration_ms": 120.5,
            "p95_duration_ms": 250.0,
            "average_steps": 4.2,
        }

    async def token_usage_by_model(self):
        return [
            {
                "model": "mock-model",
                "prompt_tokens": 100,
                "completion_tokens": 50,
                "total_tokens": 150,
                "estimated_cost": 0.01,
                "call_count": 2,
            }
        ]

    async def tool_error_rates(self):
        return [
            {
                "tool_name": "calculator",
                "call_count": 4,
                "error_count": 1,
                "error_rate": 0.25,
            }
        ]


@pytest.fixture
async def analytics_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    app.dependency_overrides[get_analytics_service] = lambda: AnalyticsService(
        AnalyticsStoreStub()  # type: ignore[arg-type]
    )
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer development-api-token"},
    ) as client:
        yield client
    app.dependency_overrides.clear()


async def test_analytics_endpoints_return_aggregates(
    analytics_client: AsyncClient,
) -> None:
    overview = await analytics_client.get("/api/v1/analytics/overview")
    llm = await analytics_client.get("/api/v1/analytics/llm")
    tools = await analytics_client.get("/api/v1/analytics/tools")

    assert overview.status_code == 200
    assert overview.json()["success_rate"] == 0.8
    assert llm.json()[0]["total_tokens"] == 150
    assert tools.json()[0]["error_rate"] == 0.25
