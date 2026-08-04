import asyncio
from datetime import UTC, datetime
from uuid import UUID, uuid4

import pytest

from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.streaming import (
    RunEventStreamService,
    SSEConnectionLimiter,
    SSEConnectionLimitExceededError,
    format_sse_event,
)


class EventStoreStub:
    def __init__(self, events: tuple[RunStreamEvent, ...] = ()) -> None:
        self.events = events
        self.cursors: list[int] = []

    async def run_exists(self, run_id: UUID) -> bool:
        return True

    async def list_after(self, run_id, *, after_id, limit):
        self.cursors.append(after_id)
        return tuple(event for event in self.events if (event.id or 0) > after_id)[
            :limit
        ]


class DisconnectStub:
    def __init__(self, disconnected: bool = False) -> None:
        self.disconnected = disconnected

    async def is_disconnected(self) -> bool:
        return self.disconnected


def event(event_id: int, event_type: RunStreamEventType) -> RunStreamEvent:
    return RunStreamEvent(
        id=event_id,
        run_id=uuid4(),
        event_type=event_type,
        payload={"status": event_type.value},
        created_at=datetime.now(UTC),
    )


async def test_stream_replays_from_cursor_and_closes_on_terminal_event() -> None:
    run_id = uuid4()
    store = EventStoreStub(
        (
            event(1, RunStreamEventType.RUN_STARTED),
            event(2, RunStreamEventType.STEP_COMPLETED),
            event(3, RunStreamEventType.RUN_COMPLETED),
        )
    )
    service = RunEventStreamService(
        store=store,
        limiter=SSEConnectionLimiter(1),
        heartbeat_seconds=10,
        poll_interval_seconds=0.001,
        batch_size=10,
    )

    chunks = [
        chunk
        async for chunk in service.stream(
            run_id, after_id=1, disconnect=DisconnectStub()
        )
    ]

    assert [chunk.splitlines()[1] for chunk in chunks] == [
        "event: step.completed",
        "event: run.completed",
    ]
    assert store.cursors == [1]


async def test_connection_limiter_rejects_and_releases() -> None:
    limiter = SSEConnectionLimiter(1)
    await limiter.acquire()

    with pytest.raises(SSEConnectionLimitExceededError):
        await limiter.acquire()

    await limiter.release()
    await limiter.acquire()
    assert limiter.active == 1
    await limiter.release()


async def test_stream_emits_heartbeat_while_waiting() -> None:
    service = RunEventStreamService(
        store=EventStoreStub(),
        limiter=SSEConnectionLimiter(1),
        heartbeat_seconds=0.001,
        poll_interval_seconds=0.002,
        batch_size=10,
    )
    stream = service.stream(uuid4(), after_id=0, disconnect=DisconnectStub())

    async with asyncio.timeout(0.1):
        chunk = await anext(stream)
    await stream.aclose()

    assert chunk == ": heartbeat\n\n"


def test_sse_payload_contains_no_internal_reasoning() -> None:
    rendered = format_sse_event(event(7, RunStreamEventType.PLAN_CREATED))

    assert "id: 7" in rendered
    assert "chain-of-thought" not in rendered
    assert "rationale" not in rendered
