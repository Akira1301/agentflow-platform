from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agentflow.agents.api.dependencies import get_agent_service
from agentflow.agents.application.service import AgentService
from tests.agents_fakes import InMemoryAgentUnitOfWork


@pytest.fixture
async def agents_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    unit_of_work = InMemoryAgentUnitOfWork()
    app.dependency_overrides[get_agent_service] = lambda: AgentService(unit_of_work)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer development-api-token"},
    ) as client:
        yield client
    app.dependency_overrides.clear()


def agent_payload(name: str = "Research agent") -> dict[str, object]:
    return {
        "name": name,
        "description": "Searches documentation",
        "system_prompt": "Answer with sources",
        "model": "gpt-4o-mini",
        "temperature": 0.4,
        "max_steps": 8,
        "timeout_seconds": 120,
        "tool_names": ["calculator"],
    }


async def create_agent(client: AsyncClient, name: str = "Research agent") -> dict:
    response = await client.post("/agents", json=agent_payload(name))
    assert response.status_code == 201
    return response.json()


async def test_create_and_get_agent(agents_client: AsyncClient) -> None:
    created = await create_agent(agents_client)

    response = await agents_client.get(f"/agents/{created['id']}")

    assert response.status_code == 200
    assert response.json() == created
    assert created["status"] == "draft"
    assert created["version"] == 1
    assert created["tool_names"] == ["calculator"]


async def test_update_agent_and_reject_stale_version(
    agents_client: AsyncClient,
) -> None:
    created = await create_agent(agents_client)
    url = f"/agents/{created['id']}"

    response = await agents_client.patch(
        url, json={"version": 1, "name": "Updated agent", "max_steps": 12}
    )

    assert response.status_code == 200
    assert response.json()["name"] == "Updated agent"
    assert response.json()["version"] == 2

    conflict = await agents_client.patch(
        url, json={"version": 1, "description": "stale change"}
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "version_conflict"


async def test_list_supports_pagination_and_status_filter(
    agents_client: AsyncClient,
) -> None:
    first = await create_agent(agents_client, "First")
    await create_agent(agents_client, "Second")
    await agents_client.post(f"/agents/{first['id']}/activate", json={"version": 1})

    response = await agents_client.get(
        "/agents", params={"status": "draft", "offset": 0, "limit": 1}
    )

    assert response.status_code == 200
    body = response.json()
    assert body["total"] == 1
    assert body["offset"] == 0
    assert body["limit"] == 1
    assert [agent["name"] for agent in body["items"]] == ["Second"]


async def test_activate_deactivate_and_delete_agent(
    agents_client: AsyncClient,
) -> None:
    created = await create_agent(agents_client)
    url = f"/agents/{created['id']}"

    activated = await agents_client.post(f"{url}/activate", json={"version": 1})
    assert activated.status_code == 200
    assert activated.json()["status"] == "active"
    assert activated.json()["version"] == 2

    forbidden = await agents_client.delete(url, params={"version": 2})
    assert forbidden.status_code == 409
    assert forbidden.json()["error"]["code"] == "agent_state_conflict"

    deactivated = await agents_client.post(f"{url}/deactivate", json={"version": 2})
    assert deactivated.status_code == 200
    assert deactivated.json()["status"] == "disabled"

    deleted = await agents_client.delete(url, params={"version": 3})
    assert deleted.status_code == 204
    assert (await agents_client.get(url)).status_code == 404


@pytest.mark.parametrize(
    "payload",
    [
        agent_payload("   "),
        {**agent_payload(), "temperature": 2.1},
        {**agent_payload(), "max_steps": 51},
        {**agent_payload(), "timeout_seconds": 4},
    ],
)
async def test_create_validates_agent_fields(
    agents_client: AsyncClient, payload: dict[str, object]
) -> None:
    response = await agents_client.post("/agents", json=payload)

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
