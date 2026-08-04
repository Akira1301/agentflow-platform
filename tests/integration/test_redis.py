import asyncio
import os
from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from redis.asyncio import Redis

from agentflow.coordination.redis import RedisRunCoordinationStore

pytestmark = pytest.mark.integration


@pytest.fixture
async def coordination() -> AsyncIterator[RedisRunCoordinationStore]:
    redis_url = os.getenv("AGENTFLOW_REDIS_URL")
    if redis_url is None:
        pytest.skip("AGENTFLOW_REDIS_URL is not configured")
    raw_client = Redis.from_url(redis_url)
    await raw_client.flushdb()
    await raw_client.aclose()
    store = RedisRunCoordinationStore(redis_url, key_prefix="agentflow-test")
    try:
        yield store
    finally:
        await store.close()


async def test_lock_can_only_be_extended_and_released_by_owner(
    coordination: RedisRunCoordinationStore,
) -> None:
    run_id = uuid4()
    owner = uuid4()
    stranger = uuid4()

    assert await coordination.acquire_run_lock(run_id, owner_id=owner, ttl_seconds=1)
    assert not await coordination.acquire_run_lock(
        run_id, owner_id=stranger, ttl_seconds=1
    )
    assert not await coordination.extend_run_lock(
        run_id, owner_id=stranger, ttl_seconds=1
    )
    assert not await coordination.release_run_lock(run_id, owner_id=stranger)
    assert await coordination.extend_run_lock(run_id, owner_id=owner, ttl_seconds=1)
    assert await coordination.release_run_lock(run_id, owner_id=owner)


async def test_abandoned_lock_expires_and_can_be_reacquired(
    coordination: RedisRunCoordinationStore,
) -> None:
    run_id = uuid4()
    first_owner = uuid4()
    second_owner = uuid4()
    assert await coordination.acquire_run_lock(
        run_id, owner_id=first_owner, ttl_seconds=0.05
    )

    await asyncio.sleep(0.08)

    assert await coordination.acquire_run_lock(
        run_id, owner_id=second_owner, ttl_seconds=1
    )


async def test_idempotency_and_cancellation_records_have_ttl(
    coordination: RedisRunCoordinationStore,
) -> None:
    event_id = uuid4()
    run_id = uuid4()

    await coordination.mark_event_processed(event_id, ttl_seconds=1)
    await coordination.request_cancellation(run_id, ttl_seconds=1)
    assert await coordination.is_event_processed(event_id)
    assert await coordination.is_cancellation_requested(run_id)

    await asyncio.sleep(1.1)

    assert not await coordination.is_event_processed(event_id)
    assert not await coordination.is_cancellation_requested(run_id)
