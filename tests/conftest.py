from collections.abc import AsyncIterator

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agentflow.application import create_app
from agentflow.core.config import Settings


class ReadyStub:
    def __init__(self, ready: bool) -> None:
        self._ready = ready

    async def is_ready(self) -> bool:
        return self._ready


@pytest.fixture
def app() -> FastAPI:
    settings = Settings(
        database_url="postgresql+asyncpg://agentflow:agentflow@localhost/agentflow"
    )
    app = create_app(settings)
    app.state.readiness_service = ReadyStub(ready=True)
    return app


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[AsyncClient]:

    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer development-api-token"},
    ) as test_client:
        yield test_client
