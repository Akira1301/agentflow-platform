from fastapi import FastAPI
from httpx import AsyncClient


def test_application_registers_builtin_tools(app: FastAPI) -> None:
    assert [tool.name for tool in app.state.tool_registry.list()] == [
        "calculator",
        "execute_readonly_sql",
        "query_metrics",
        "search_knowledge",
        "search_logs",
    ]


async def test_business_api_requires_bearer_token(client: AsyncClient) -> None:
    response = await client.get("/agents", headers={"Authorization": ""})

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


async def test_lifespan_closes_database(app: FastAPI) -> None:
    database_closed = False
    llm_provider_closed = False

    async def close_database() -> None:
        nonlocal database_closed
        database_closed = True

    async def close_llm_provider() -> None:
        nonlocal llm_provider_closed
        llm_provider_closed = True

    app.state.database.close = close_database
    app.state.llm_provider.close = close_llm_provider

    async with app.router.lifespan_context(app):
        assert not database_closed
        assert not llm_provider_closed

    assert database_closed
    assert llm_provider_closed
