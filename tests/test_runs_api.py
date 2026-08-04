from collections.abc import AsyncIterator
from uuid import UUID, uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agentflow.runs.api.dependencies import get_run_service
from agentflow.runs.application.service import RunService
from agentflow.runs.domain.repository import AgentRunConfiguration
from tests.runs_fakes import InMemoryRunUnitOfWork


@pytest.fixture
async def runs_api(
    app: FastAPI,
) -> AsyncIterator[tuple[AsyncClient, InMemoryRunUnitOfWork, UUID]]:
    unit_of_work = InMemoryRunUnitOfWork()
    active_agent_id = uuid4()
    unit_of_work.agent_configurations.items[active_agent_id] = AgentRunConfiguration(
        is_active=True, max_steps=12
    )
    app.dependency_overrides[get_run_service] = lambda: RunService(unit_of_work)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer development-api-token"},
    ) as client:
        yield client, unit_of_work, active_agent_id
    app.dependency_overrides.clear()


async def test_create_and_get_queued_run(
    runs_api: tuple[AsyncClient, InMemoryRunUnitOfWork, UUID],
) -> None:
    client, _, agent_id = runs_api

    created = await client.post(
        "/api/v1/runs",
        json={"agent_id": str(agent_id), "input": {"question": "Hello"}},
    )

    assert created.status_code == 201
    body = created.json()
    assert body["status"] == "queued"
    assert body["current_step"] == 0
    assert body["max_steps"] == 12
    assert body["version"] == 1

    fetched = await client.get(f"/api/v1/runs/{body['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == body


async def test_create_requires_existing_active_agent(
    runs_api: tuple[AsyncClient, InMemoryRunUnitOfWork, UUID],
) -> None:
    client, unit_of_work, _ = runs_api
    inactive_id = uuid4()
    unit_of_work.agent_configurations.items[inactive_id] = AgentRunConfiguration(
        is_active=False, max_steps=5
    )

    missing = await client.post(
        "/api/v1/runs", json={"agent_id": str(uuid4()), "input": {}}
    )
    inactive = await client.post(
        "/api/v1/runs", json={"agent_id": str(inactive_id), "input": {}}
    )

    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "agent_not_found"
    assert inactive.status_code == 409
    assert inactive.json()["error"]["code"] == "run_state_conflict"


async def test_get_steps_returns_ordered_steps(
    runs_api: tuple[AsyncClient, InMemoryRunUnitOfWork, UUID],
) -> None:
    client, unit_of_work, agent_id = runs_api
    created = (
        await client.post("/api/v1/runs", json={"agent_id": str(agent_id), "input": {}})
    ).json()
    run_id = UUID(created["id"])

    from agentflow.runs.domain.entities import RunStep

    await unit_of_work.steps.add(
        RunStep.create(
            run_id=run_id,
            sequence_number=2,
            node_name="tool",
            input={},
            idempotency_key="step-2",
        )
    )
    await unit_of_work.steps.add(
        RunStep.create(
            run_id=run_id,
            sequence_number=1,
            node_name="llm",
            input={},
            idempotency_key="step-1",
        )
    )

    response = await client.get(f"/api/v1/runs/{run_id}/steps")

    assert response.status_code == 200
    assert [step["sequence_number"] for step in response.json()] == [1, 2]


async def test_cancel_run_and_reject_version_conflict(
    runs_api: tuple[AsyncClient, InMemoryRunUnitOfWork, UUID],
) -> None:
    client, _, agent_id = runs_api
    created = (
        await client.post("/api/v1/runs", json={"agent_id": str(agent_id), "input": {}})
    ).json()
    url = f"/api/v1/runs/{created['id']}/cancel"

    cancelled = await client.post(url, json={"version": 1})
    conflict = await client.post(url, json={"version": 1})
    terminal_conflict = await client.post(url, json={"version": 2})

    assert cancelled.status_code == 200
    assert cancelled.json()["status"] == "cancelled"
    assert cancelled.json()["finished_at"] is not None
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "version_conflict"
    assert terminal_conflict.status_code == 409
    assert terminal_conflict.json()["error"]["code"] == "run_state_conflict"
