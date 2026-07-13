from uuid import UUID

from httpx import AsyncClient


async def test_health_returns_ok(client: AsyncClient) -> None:
    response = await client.get("/health")

    assert response.status_code == 200
    assert response.json() == {"status": "ok"}
    UUID(response.headers["X-Correlation-ID"])


async def test_health_preserves_valid_correlation_id(client: AsyncClient) -> None:
    correlation_id = "67e55044-10b1-426f-9247-bb680e5fe0c8"

    response = await client.get("/health", headers={"X-Correlation-ID": correlation_id})

    assert response.headers["X-Correlation-ID"] == correlation_id
