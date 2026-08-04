from collections.abc import Awaitable
from typing import TypeVar
from uuid import UUID

from redis.asyncio import Redis
from redis.exceptions import RedisError

from agentflow.coordination.errors import CoordinationUnavailableError

ResultT = TypeVar("ResultT")

_RELEASE_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('del', KEYS[1])
end
return 0
"""

_EXTEND_SCRIPT = """
if redis.call('get', KEYS[1]) == ARGV[1] then
  return redis.call('pexpire', KEYS[1], ARGV[2])
end
return 0
"""


class RedisRunCoordinationStore:
    def __init__(
        self,
        url: str,
        *,
        key_prefix: str = "agentflow",
        socket_timeout_seconds: float = 1,
    ) -> None:
        self._redis = Redis.from_url(
            url,
            decode_responses=True,
            socket_timeout=socket_timeout_seconds,
            socket_connect_timeout=socket_timeout_seconds,
            health_check_interval=30,
        )
        self._prefix = key_prefix.rstrip(":")

    async def acquire_run_lock(
        self, run_id: UUID, *, owner_id: UUID, ttl_seconds: float
    ) -> bool:
        result = await self._execute(
            self._redis.set(
                self._lock_key(run_id),
                str(owner_id),
                nx=True,
                px=_milliseconds(ttl_seconds),
            )
        )
        return bool(result)

    async def extend_run_lock(
        self, run_id: UUID, *, owner_id: UUID, ttl_seconds: float
    ) -> bool:
        result = await self._execute(
            self._redis.eval(
                _EXTEND_SCRIPT,
                1,
                self._lock_key(run_id),
                str(owner_id),
                _milliseconds(ttl_seconds),
            )
        )
        return bool(result)

    async def release_run_lock(self, run_id: UUID, *, owner_id: UUID) -> bool:
        result = await self._execute(
            self._redis.eval(
                _RELEASE_SCRIPT,
                1,
                self._lock_key(run_id),
                str(owner_id),
            )
        )
        return bool(result)

    async def is_event_processed(self, event_id: UUID) -> bool:
        return bool(await self._execute(self._redis.exists(self._event_key(event_id))))

    async def mark_event_processed(self, event_id: UUID, *, ttl_seconds: int) -> None:
        await self._execute(
            self._redis.set(self._event_key(event_id), "1", ex=ttl_seconds)
        )

    async def request_cancellation(self, run_id: UUID, *, ttl_seconds: int) -> None:
        await self._execute(
            self._redis.set(self._cancellation_key(run_id), "1", ex=ttl_seconds)
        )

    async def is_cancellation_requested(self, run_id: UUID) -> bool:
        return bool(
            await self._execute(self._redis.exists(self._cancellation_key(run_id)))
        )

    async def clear_cancellation(self, run_id: UUID) -> None:
        await self._execute(self._redis.delete(self._cancellation_key(run_id)))

    async def close(self) -> None:
        await self._redis.aclose()

    async def _execute(self, operation: Awaitable[ResultT]) -> ResultT:
        try:
            return await operation
        except (RedisError, OSError, TimeoutError) as error:
            raise CoordinationUnavailableError("Redis is unavailable") from error

    def _lock_key(self, run_id: UUID) -> str:
        return f"{self._prefix}:run:{run_id}:lock"

    def _event_key(self, event_id: UUID) -> str:
        return f"{self._prefix}:event:{event_id}:processed"

    def _cancellation_key(self, run_id: UUID) -> str:
        return f"{self._prefix}:run:{run_id}:cancelled"


def _milliseconds(seconds: float) -> int:
    return max(1, int(seconds * 1000))
