import asyncio
import json
from collections.abc import AsyncIterator
from time import monotonic
from typing import Protocol
from uuid import UUID

from agentflow.runs.events import RunStreamEvent, RunStreamEventType

TERMINAL_STREAM_EVENTS = {
    RunStreamEventType.RUN_COMPLETED,
    RunStreamEventType.RUN_FAILED,
    RunStreamEventType.RUN_CANCELLED,
}


class RunStreamEventStore(Protocol):
    async def run_exists(self, run_id: UUID) -> bool: ...

    async def list_after(
        self, run_id: UUID, *, after_id: int, limit: int
    ) -> tuple[RunStreamEvent, ...]: ...


class SSEConnectionLimitExceededError(Exception):
    pass


class SSEConnectionLimiter:
    def __init__(self, max_connections: int) -> None:
        self._max_connections = max_connections
        self._active = 0
        self._lock = asyncio.Lock()

    @property
    def active(self) -> int:
        return self._active

    async def acquire(self) -> None:
        async with self._lock:
            if self._active >= self._max_connections:
                raise SSEConnectionLimitExceededError
            self._active += 1

    async def release(self) -> None:
        async with self._lock:
            if self._active > 0:
                self._active -= 1


class DisconnectChecker(Protocol):
    async def is_disconnected(self) -> bool: ...


class RunEventStreamService:
    def __init__(
        self,
        *,
        store: RunStreamEventStore,
        limiter: SSEConnectionLimiter,
        heartbeat_seconds: float,
        poll_interval_seconds: float,
        batch_size: int,
    ) -> None:
        self._store = store
        self._limiter = limiter
        self._heartbeat_seconds = heartbeat_seconds
        self._poll_interval_seconds = poll_interval_seconds
        self._batch_size = batch_size

    async def run_exists(self, run_id: UUID) -> bool:
        return await self._store.run_exists(run_id)

    async def acquire_connection(self) -> None:
        await self._limiter.acquire()

    async def release_connection(self) -> None:
        await self._limiter.release()

    async def stream(
        self,
        run_id: UUID,
        *,
        after_id: int,
        disconnect: DisconnectChecker,
    ) -> AsyncIterator[str]:
        cursor = after_id
        next_heartbeat = monotonic() + self._heartbeat_seconds
        while True:
            if await disconnect.is_disconnected():
                return
            events = await self._store.list_after(
                run_id, after_id=cursor, limit=self._batch_size
            )
            if events:
                for event in events:
                    assert event.id is not None
                    cursor = event.id
                    yield format_sse_event(event)
                    if event.event_type in TERMINAL_STREAM_EVENTS:
                        return
                next_heartbeat = monotonic() + self._heartbeat_seconds
                continue
            if monotonic() >= next_heartbeat:
                yield ": heartbeat\n\n"
                next_heartbeat = monotonic() + self._heartbeat_seconds
            await asyncio.sleep(self._poll_interval_seconds)


def format_sse_event(event: RunStreamEvent) -> str:
    data = json.dumps(event.payload, ensure_ascii=False, separators=(",", ":"))
    return f"id: {event.id}\nevent: {event.event_type.value}\ndata: {data}\n\n"
