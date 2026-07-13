from fastapi import FastAPI
from httpx import AsyncClient


class NotReadyStub:
    async def is_ready(self) -> bool:
        return False


async def test_readiness_returns_ready(client: AsyncClient) -> None:
    response = await client.get("/ready")

    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


async def test_readiness_returns_service_unavailable(
    client: AsyncClient,
    app: FastAPI,
) -> None:
    app.state.readiness_service = NotReadyStub()

    response = await client.get("/ready")

    assert response.status_code == 503
    body = response.json()
    assert body["error"]["code"] == "http_error"
    assert body["error"]["message"] == "Database is unavailable"
    assert body["error"]["correlation_id"] == response.headers["X-Correlation-ID"]
