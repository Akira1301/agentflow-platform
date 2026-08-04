from collections.abc import AsyncIterator
from uuid import UUID, uuid4

from fastapi import FastAPI
from httpx import AsyncClient

from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.streaming import (
    SSEConnectionLimitExceededError,
    format_sse_event,
)


class StreamServiceStub:
    def __init__(self, *, exists: bool = True, at_limit: bool = False) -> None:
        self.exists = exists
        self.at_limit = at_limit
        self.after_id: int | None = None
        self.released = False

    async def run_exists(self, run_id: UUID) -> bool:
        return self.exists

    async def acquire_connection(self) -> None:
        if self.at_limit:
            raise SSEConnectionLimitExceededError

    async def release_connection(self) -> None:
        self.released = True

    async def stream(self, run_id, *, after_id, disconnect) -> AsyncIterator[str]:
        self.after_id = after_id
        yield format_sse_event(
            RunStreamEvent(
                id=42,
                run_id=run_id,
                event_type=RunStreamEventType.RUN_COMPLETED,
                payload={"status": "completed"},
                created_at=None,  # type: ignore[arg-type]
            )
        )


async def test_stream_requires_authorization(client: AsyncClient) -> None:
    response = await client.get(f"/api/v1/runs/{uuid4()}/stream")

    assert response.status_code == 401
    assert response.headers["www-authenticate"] == "Bearer"


async def test_stream_replays_after_last_event_id(
    app: FastAPI, client: AsyncClient
) -> None:
    service = StreamServiceStub()
    app.state.run_event_stream_service = service

    response = await client.get(
        f"/api/v1/runs/{uuid4()}/stream",
        headers={
            "Authorization": "Bearer development-sse-token",
            "Last-Event-ID": "41",
        },
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert "id: 42\nevent: run.completed" in response.text
    assert service.after_id == 41
    assert service.released


async def test_stream_rejects_invalid_cursor_and_connection_overflow(
    app: FastAPI, client: AsyncClient
) -> None:
    headers = {"Authorization": "Bearer development-sse-token"}
    invalid = await client.get(
        f"/api/v1/runs/{uuid4()}/stream",
        headers={**headers, "Last-Event-ID": "invalid"},
    )
    app.state.run_event_stream_service = StreamServiceStub(at_limit=True)
    overflow = await client.get(f"/api/v1/runs/{uuid4()}/stream", headers=headers)

    assert invalid.status_code == 400
    assert overflow.status_code == 429
