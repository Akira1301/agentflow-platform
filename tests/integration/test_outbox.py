import asyncio
import os
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, update

from agentflow.agents.domain.entity import Agent
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.agents.infrastructure.repository import SqlAlchemyAgentRepository
from agentflow.infrastructure.database.connection import Database
from agentflow.messaging.contracts import RUN_REQUESTED
from agentflow.messaging.kafka import KafkaConsumer, KafkaProducer
from agentflow.messaging.models import OutboxEventModel
from agentflow.messaging.outbox import OutboxEvent, OutboxStatus
from agentflow.messaging.outbox_repository import (
    SqlAlchemyOutboxRepository,
    SqlAlchemyOutboxStore,
)
from agentflow.messaging.outbox_service import OutboxPublisher
from agentflow.messaging.serialization import deserialize_run_requested
from agentflow.runs.application.service import RunService
from agentflow.runs.infrastructure.models import RunModel
from agentflow.runs.infrastructure.unit_of_work import SqlAlchemyRunUnitOfWork

pytestmark = pytest.mark.integration


@pytest.fixture
async def outbox_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")
    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(OutboxEventModel.__table__.drop, checkfirst=True)
        await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.create)
        await connection.run_sync(RunModel.__table__.create)
        await connection.run_sync(OutboxEventModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(OutboxEventModel.__table__.drop, checkfirst=True)
            await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
            await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await database.close()


def make_event() -> OutboxEvent:
    run_id = uuid4()
    return OutboxEvent.create(
        aggregate_type="Run",
        aggregate_id=run_id,
        event_type=RUN_REQUESTED,
        payload={"run_id": str(run_id), "agent_id": str(uuid4())},
        correlation_id=uuid4(),
    )


async def add_events(database: Database, *events: OutboxEvent) -> None:
    async with database.session_factory() as session, session.begin():
        repository = SqlAlchemyOutboxRepository(session)
        for event in events:
            await repository.add(event)


async def test_run_and_requested_event_are_committed_together(
    outbox_database: Database,
) -> None:
    agent = Agent.create(
        name="Outbox agent",
        description="",
        system_prompt="Help",
        model="mock",
        temperature=0,
        max_steps=5,
        timeout_seconds=30,
    )
    agent.activate()
    async with outbox_database.session_factory() as session, session.begin():
        await SqlAlchemyAgentRepository(session).add(agent)

    correlation_id = uuid4()
    async with outbox_database.session_factory() as session:
        run = await RunService(
            SqlAlchemyRunUnitOfWork(session), correlation_id=correlation_id
        ).create(agent_id=agent.id, input={"question": "hello"})

    async with outbox_database.session_factory() as session:
        stored_run = await session.get(RunModel, run.id)
        event = await session.scalar(
            select(OutboxEventModel).where(OutboxEventModel.aggregate_id == run.id)
        )
    assert stored_run is not None
    assert event is not None
    assert event.event_type == RUN_REQUESTED
    assert event.correlation_id == correlation_id
    assert event.status is OutboxStatus.PENDING


async def test_concurrent_claims_never_overlap(outbox_database: Database) -> None:
    events = tuple(make_event() for _ in range(8))
    await add_events(outbox_database, *events)
    first = SqlAlchemyOutboxStore(outbox_database.session_factory)
    second = SqlAlchemyOutboxStore(outbox_database.session_factory)

    claimed = await asyncio.gather(
        first.claim_batch(batch_size=4, lock_timeout_seconds=60),
        second.claim_batch(batch_size=4, lock_timeout_seconds=60),
    )

    first_ids = {event.id for event in claimed[0]}
    second_ids = {event.id for event in claimed[1]}
    assert first_ids.isdisjoint(second_ids)
    assert first_ids | second_ids == {event.id for event in events}


async def test_retry_uses_backoff_and_delays_next_claim(
    outbox_database: Database,
) -> None:
    event = make_event()
    await add_events(outbox_database, event)
    store = SqlAlchemyOutboxStore(outbox_database.session_factory)
    claimed = (await store.claim_batch(batch_size=1, lock_timeout_seconds=60))[0]

    before_retry = datetime.now(UTC)
    await store.schedule_retry(
        claimed,
        error="broker unavailable",
        base_delay_seconds=60,
        max_delay_seconds=300,
    )

    async with outbox_database.session_factory() as session:
        row = await session.get(OutboxEventModel, event.id)
    assert row is not None
    assert row.status is OutboxStatus.PENDING
    assert row.retry_count == 1
    assert row.last_error == "broker unavailable"
    assert row.available_at >= before_retry + timedelta(seconds=59)
    assert await store.claim_batch(batch_size=1, lock_timeout_seconds=60) == ()


async def test_stale_processing_event_is_recovered(outbox_database: Database) -> None:
    event = make_event()
    await add_events(outbox_database, event)
    async with outbox_database.session_factory() as session, session.begin():
        await session.execute(
            update(OutboxEventModel)
            .where(OutboxEventModel.id == event.id)
            .values(
                status=OutboxStatus.PROCESSING,
                locked_at=datetime.now(UTC) - timedelta(minutes=10),
            )
        )

    recovered = await SqlAlchemyOutboxStore(
        outbox_database.session_factory
    ).claim_batch(batch_size=1, lock_timeout_seconds=60)

    assert [item.id for item in recovered] == [event.id]
    assert recovered[0].locked_at is not None


async def test_permanently_failed_event_is_not_reclaimed(
    outbox_database: Database,
) -> None:
    event = make_event()
    await add_events(outbox_database, event)
    store = SqlAlchemyOutboxStore(outbox_database.session_factory)
    claimed = (await store.claim_batch(batch_size=1, lock_timeout_seconds=60))[0]

    await store.mark_failed(claimed, error="invalid payload")

    async with outbox_database.session_factory() as session:
        row = await session.get(OutboxEventModel, event.id)
    assert row is not None
    assert row.status is OutboxStatus.FAILED
    assert row.last_error == "invalid payload"
    assert await store.claim_batch(batch_size=1, lock_timeout_seconds=60) == ()


async def test_refresh_claim_keeps_processing_event_owned(
    outbox_database: Database,
) -> None:
    event = make_event()
    await add_events(outbox_database, event)
    store = SqlAlchemyOutboxStore(outbox_database.session_factory)
    claimed = (await store.claim_batch(batch_size=1, lock_timeout_seconds=60))[0]
    original_locked_at = claimed.locked_at

    refreshed = await store.refresh_claim(claimed)

    assert refreshed.locked_at is not None
    assert refreshed.locked_at != original_locked_at
    await store.mark_published(refreshed)


async def test_outbox_publisher_sends_to_kafka_and_marks_published(
    outbox_database: Database,
) -> None:
    bootstrap_servers = os.getenv("AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS")
    if bootstrap_servers is None:
        pytest.skip("AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS is not configured")
    suffix = uuid4().hex
    topic = f"agentflow.outbox.{suffix}"
    event = make_event()
    await add_events(outbox_database, event)
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        client_id=f"outbox-test-{suffix}",
        request_timeout_seconds=10,
    )
    await producer.start()
    try:
        published = await OutboxPublisher(
            store=SqlAlchemyOutboxStore(outbox_database.session_factory),
            producer=producer,
            requested_topic=topic,
            events_topic=f"{topic}.events",
            analytics_topic=f"{topic}.analytics",
            batch_size=10,
            poll_interval_seconds=0.01,
            retry_base_delay_seconds=1,
            retry_max_delay_seconds=60,
            lock_timeout_seconds=60,
        ).publish_batch()
    finally:
        await producer.stop()
    assert published == 1

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        client_id=f"outbox-consumer-{suffix}",
        group_id=f"outbox-group-{suffix}",
        max_poll_interval_seconds=60,
    )
    await consumer.start()
    try:
        async with asyncio.timeout(15):
            message = await consumer.getone()
    finally:
        await consumer.stop()
    assert deserialize_run_requested(message.value).event_id == event.id
    async with outbox_database.session_factory() as session:
        row = await session.get(OutboxEventModel, event.id)
    assert row is not None
    assert row.status is OutboxStatus.PUBLISHED
    assert row.published_at is not None
