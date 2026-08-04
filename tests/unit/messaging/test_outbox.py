from copy import deepcopy
from datetime import UTC, datetime
from uuid import uuid4

from agentflow.messaging.contracts import RUN_REQUESTED
from agentflow.messaging.outbox import OutboxEvent, OutboxStatus
from agentflow.messaging.outbox_service import OutboxPublisher
from agentflow.messaging.serialization import deserialize_run_requested


class StoreStub:
    def __init__(self, event: OutboxEvent) -> None:
        self.event = event
        self.published: list[OutboxEvent] = []
        self.retried: list[tuple[OutboxEvent, str]] = []
        self.failed: list[tuple[OutboxEvent, str]] = []

    async def pending_count(self) -> int:
        return 1

    async def claim_batch(self, *, batch_size: int, lock_timeout_seconds: float):
        event = deepcopy(self.event)
        event.claim(now=datetime.now(UTC))
        return (event,)

    async def mark_published(self, event: OutboxEvent) -> None:
        self.published.append(event)

    async def refresh_claim(self, event: OutboxEvent) -> OutboxEvent:
        event.claim(now=datetime.now(UTC))
        return event

    async def schedule_retry(
        self,
        event: OutboxEvent,
        *,
        error: str,
        base_delay_seconds: float,
        max_delay_seconds: float,
    ) -> None:
        self.retried.append((event, error))

    async def mark_failed(self, event: OutboxEvent, *, error: str) -> None:
        self.failed.append((event, error))


class ProducerStub:
    def __init__(self, *, error: Exception | None = None) -> None:
        self.error = error
        self.records: list[tuple[str, bytes, bytes]] = []

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(self, topic: str, *, key: bytes, value: bytes) -> None:
        if self.error is not None:
            raise self.error
        self.records.append((topic, key, value))


def requested_event() -> OutboxEvent:
    run_id = uuid4()
    return OutboxEvent.create(
        aggregate_type="Run",
        aggregate_id=run_id,
        event_type=RUN_REQUESTED,
        payload={"run_id": str(run_id), "agent_id": str(uuid4())},
        correlation_id=uuid4(),
    )


def publisher(store: StoreStub, producer: ProducerStub) -> OutboxPublisher:
    return OutboxPublisher(
        store=store,
        producer=producer,
        requested_topic=RUN_REQUESTED,
        events_topic="agent.run.events",
        analytics_topic="agent.analytics.events",
        batch_size=10,
        poll_interval_seconds=0.01,
        retry_base_delay_seconds=1,
        retry_max_delay_seconds=60,
        lock_timeout_seconds=30,
    )


async def test_publisher_uses_outbox_id_as_stable_message_id() -> None:
    event = requested_event()
    store = StoreStub(event)
    producer = ProducerStub()

    count = await publisher(store, producer).publish_batch()

    assert count == 1
    assert store.published[0].id == event.id
    assert store.retried == []
    envelope = deserialize_run_requested(producer.records[0][2])
    assert envelope.event_id == event.id
    assert envelope.correlation_id == event.correlation_id


async def test_publisher_refreshes_claim_before_kafka_publish() -> None:
    event = requested_event()
    store = StoreStub(event)
    original_locked_at = event.locked_at

    await publisher(store, ProducerStub()).publish_batch()

    assert store.published[0].locked_at != original_locked_at


async def test_publisher_schedules_retry_after_temporary_failure() -> None:
    event = requested_event()
    store = StoreStub(event)

    count = await publisher(
        store, ProducerStub(error=OSError("offline"))
    ).publish_batch()

    assert count == 0
    assert store.published == []
    assert store.retried[0][0].id == event.id
    assert store.retried[0][1] == "offline"
    assert store.failed == []


async def test_publisher_marks_invalid_event_failed_without_retry() -> None:
    event = requested_event()
    event.event_type = "unsupported.event"
    store = StoreStub(event)

    count = await publisher(store, ProducerStub()).publish_batch()

    assert count == 0
    assert store.retried == []
    assert store.failed[0][0].id == event.id
    assert "Unsupported outbox event type" in store.failed[0][1]


def test_retry_delay_is_exponential_and_capped() -> None:
    event = requested_event()
    now = datetime.now(UTC)

    event.schedule_retry(
        error="first", now=now, base_delay_seconds=2, max_delay_seconds=5
    )
    assert event.retry_count == 1
    assert (event.available_at - now).total_seconds() == 2
    event.claim(now=now)
    event.schedule_retry(
        error="second", now=now, base_delay_seconds=2, max_delay_seconds=5
    )
    assert event.retry_count == 2
    assert (event.available_at - now).total_seconds() == 4
    event.claim(now=now)
    event.schedule_retry(
        error="third", now=now, base_delay_seconds=2, max_delay_seconds=5
    )
    assert event.retry_count == 3
    assert (event.available_at - now).total_seconds() == 5
    assert event.status is OutboxStatus.PENDING


def test_outbox_event_can_be_marked_permanently_failed() -> None:
    event = requested_event()
    event.claim(now=datetime.now(UTC))

    event.mark_failed(error="invalid payload")

    assert event.status is OutboxStatus.FAILED
    assert event.last_error == "invalid payload"
    assert event.locked_at is None
