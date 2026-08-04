import asyncio
from uuid import UUID, uuid4

import pytest

from agentflow.coordination.errors import (
    CoordinationUnavailableError,
    RunLockLostError,
    RunLockUnavailableError,
)
from agentflow.messaging.contracts import (
    RUN_REQUESTED,
    DeadLetterPayload,
    MessageEnvelope,
    RunRequestedPayload,
)
from agentflow.messaging.errors import MessagePublishError
from agentflow.messaging.ports import ConsumedMessage
from agentflow.messaging.publisher import RunMessagePublisher
from agentflow.messaging.serialization import serialize_message
from agentflow.messaging.worker import RunWorker
from agentflow.runs.domain.entities import Run


class ProducerStub:
    def __init__(self, *, fail: bool = False) -> None:
        self.records: list[tuple[str, bytes, bytes]] = []
        self.fail = fail

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(self, topic: str, *, key: bytes, value: bytes) -> None:
        if self.fail:
            raise MessagePublishError("broker unavailable")
        self.records.append((topic, key, value))


class ConsumerStub:
    def __init__(self) -> None:
        self.committed: list[ConsumedMessage] = []
        self.rewound: list[ConsumedMessage] = []

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def getone(self) -> ConsumedMessage:
        raise AssertionError("getone is not used by process tests")

    async def commit(self, message: ConsumedMessage) -> None:
        self.committed.append(message)

    async def rewind(self, message: ConsumedMessage) -> None:
        self.rewound.append(message)


class OneMessageConsumer(ConsumerStub):
    def __init__(self, message: ConsumedMessage) -> None:
        super().__init__()
        self._message = message
        self._delivered = False

    async def getone(self) -> ConsumedMessage:
        if not self._delivered:
            self._delivered = True
            return self._message
        await asyncio.Event().wait()
        raise AssertionError("unreachable")


class RunLoaderStub:
    def __init__(self, run: Run) -> None:
        self.run = run

    async def get(self, run_id: UUID) -> Run | None:
        return self.run if self.run.id == run_id else None


class WorkflowStub:
    def __init__(self, loader: RunLoaderStub, *, delay: float = 0) -> None:
        self.loader = loader
        self.delay = delay
        self.mark_running_calls = 0
        self.execute_calls = 0
        self.started = asyncio.Event()
        self.cancelled = False
        self.fail_interrupted_calls = 0

    async def mark_running(
        self, run_id: UUID, *, correlation_id: UUID, causation_id: UUID | None
    ) -> None:
        assert run_id == self.loader.run.id
        self.correlation_id = correlation_id
        self.causation_id = causation_id
        self.mark_running_calls += 1
        self.loader.run.start()

    async def execute(
        self,
        run_id: UUID,
        *,
        start_run: bool = True,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ):
        assert run_id == self.loader.run.id
        assert start_run is False
        self.correlation_id = correlation_id
        self.causation_id = causation_id
        self.execute_calls += 1
        self.started.set()
        try:
            if self.delay:
                await asyncio.sleep(self.delay)
        except asyncio.CancelledError:
            self.cancelled = True
            raise
        self.loader.run.complete({"summary": "done"})

    async def fail_interrupted(
        self, run_id: UUID, *, correlation_id: UUID, causation_id: UUID | None
    ) -> None:
        self.fail_interrupted_calls += 1
        self.loader.run.fail("Workflow execution was interrupted")


class CoordinationStub:
    def __init__(self, *, unavailable: bool = False) -> None:
        self.unavailable = unavailable
        self.owner: UUID | None = None
        self.processed: set[UUID] = set()
        self.cancelled_runs: set[UUID] = set()
        self.extend_calls = 0

    def _check(self) -> None:
        if self.unavailable:
            raise CoordinationUnavailableError("offline")

    async def acquire_run_lock(
        self, run_id: UUID, *, owner_id: UUID, ttl_seconds: float
    ) -> bool:
        self._check()
        if self.owner is not None:
            return False
        self.owner = owner_id
        return True

    async def extend_run_lock(
        self, run_id: UUID, *, owner_id: UUID, ttl_seconds: float
    ) -> bool:
        self._check()
        self.extend_calls += 1
        return self.owner == owner_id

    async def release_run_lock(self, run_id: UUID, *, owner_id: UUID) -> bool:
        self._check()
        if self.owner != owner_id:
            return False
        self.owner = None
        return True

    async def is_event_processed(self, event_id: UUID) -> bool:
        self._check()
        return event_id in self.processed

    async def mark_event_processed(self, event_id: UUID, *, ttl_seconds: int) -> None:
        self._check()
        self.processed.add(event_id)

    async def request_cancellation(self, run_id: UUID, *, ttl_seconds: int) -> None:
        self._check()
        self.cancelled_runs.add(run_id)

    async def is_cancellation_requested(self, run_id: UUID) -> bool:
        self._check()
        return run_id in self.cancelled_runs

    async def clear_cancellation(self, run_id: UUID) -> None:
        self._check()
        self.cancelled_runs.discard(run_id)

    async def close(self) -> None:
        return None


def make_message(run: Run) -> tuple[ConsumedMessage, UUID, UUID]:
    correlation_id = uuid4()
    envelope = MessageEnvelope[RunRequestedPayload](
        message_type=RUN_REQUESTED,
        correlation_id=correlation_id,
        payload=RunRequestedPayload(run_id=run.id, agent_id=run.agent_id),
    )
    return (
        ConsumedMessage(
            topic=RUN_REQUESTED,
            partition=0,
            offset=7,
            key=str(run.id).encode(),
            value=serialize_message(envelope),
        ),
        correlation_id,
        envelope.event_id,
    )


def build_worker(
    run: Run,
    producer: ProducerStub | None = None,
    *,
    coordination: CoordinationStub | None = None,
    workflow_delay: float = 0,
):
    producer = producer or ProducerStub()
    consumer = ConsumerStub()
    loader = RunLoaderStub(run)
    workflow = WorkflowStub(loader, delay=workflow_delay)
    publisher = RunMessagePublisher(
        producer,
        requested_topic=RUN_REQUESTED,
        events_topic="agent.run.events",
        dead_letter_topic="agent.run.requested.dlq",
    )
    return (
        RunWorker(
            consumer=consumer,
            publisher=publisher,
            runs=loader,
            workflow=workflow,  # type: ignore[arg-type]
            coordination=coordination,
            lock_ttl_seconds=0.05,
            heartbeat_seconds=0.01,
            idempotency_ttl_seconds=60,
        ),
        consumer,
        producer,
        workflow,
    )


async def test_worker_executes_queued_run_then_commits_command() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    message, correlation_id, causation_id = make_message(run)
    worker, consumer, producer, workflow = build_worker(run)

    await worker.process(message)

    assert workflow.mark_running_calls == 1
    assert workflow.execute_calls == 1
    assert consumer.committed == [message]
    assert workflow.correlation_id == correlation_id
    assert workflow.causation_id == causation_id
    assert producer.records == []


async def test_redelivery_of_completed_run_does_not_execute_again() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    run.start()
    run.complete({"summary": "already done"})
    message, _, _ = make_message(run)
    worker, consumer, producer, workflow = build_worker(run)

    await worker.process(message)

    assert workflow.mark_running_calls == 0
    assert workflow.execute_calls == 0
    assert consumer.committed == [message]
    assert producer.records == []


async def test_invalid_message_goes_to_dead_letter_before_commit() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    worker, consumer, producer, _ = build_worker(run)
    message = ConsumedMessage(
        topic=RUN_REQUESTED,
        partition=1,
        offset=3,
        key=None,
        value=b"invalid-json",
    )

    await worker.process(message)

    assert consumer.committed == [message]
    dead_letter = MessageEnvelope[DeadLetterPayload].model_validate_json(
        producer.records[0][2]
    )
    assert dead_letter.payload.source_offset == 3
    assert dead_letter.payload.raw_message == "invalid-json"


async def test_message_is_not_committed_when_dead_letter_publish_fails() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    worker, consumer, _, _ = build_worker(run, ProducerStub(fail=True))
    message = ConsumedMessage(
        topic=RUN_REQUESTED,
        partition=0,
        offset=1,
        key=None,
        value=b"invalid-json",
    )

    with pytest.raises(MessagePublishError):
        await worker.process(message)

    assert consumer.committed == []


async def test_two_workers_do_not_execute_the_same_run_concurrently() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    coordination = CoordinationStub()
    message, _, _ = make_message(run)
    first, first_consumer, _, first_workflow = build_worker(
        run, coordination=coordination, workflow_delay=0.05
    )
    second, second_consumer, _, second_workflow = build_worker(
        run, coordination=coordination
    )

    first_task = asyncio.create_task(first.process(message))
    await first_workflow.started.wait()
    with pytest.raises(RunLockUnavailableError):
        await second.process(message)
    await first_task

    assert first_workflow.execute_calls == 1
    assert second_workflow.execute_calls == 0
    assert first_consumer.committed == [message]
    assert second_consumer.committed == []


async def test_redelivered_event_id_is_acknowledged_without_execution() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    coordination = CoordinationStub()
    message, _, event_id = make_message(run)
    worker, consumer, _, workflow = build_worker(run, coordination=coordination)

    await worker.process(message)
    await worker.process(message)

    assert workflow.execute_calls == 1
    assert event_id in coordination.processed
    assert consumer.committed == [message, message]


async def test_heartbeat_renews_lock_during_long_workflow() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    coordination = CoordinationStub()
    message, _, _ = make_message(run)
    worker, _, _, _ = build_worker(run, coordination=coordination, workflow_delay=0.04)

    await worker.process(message)

    assert coordination.extend_calls >= 2
    assert coordination.owner is None


async def test_cancelled_run_stops_active_workflow_and_commits_command() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    coordination = CoordinationStub()
    message, _, _ = make_message(run)
    worker, consumer, _, workflow = build_worker(
        run, coordination=coordination, workflow_delay=1
    )

    task = asyncio.create_task(worker.process(message))
    await workflow.started.wait()
    run.cancel()
    await coordination.request_cancellation(run.id, ttl_seconds=60)
    await task

    assert workflow.cancelled
    assert consumer.committed == [message]


async def test_worker_defers_safely_when_redis_is_unavailable() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    message, _, _ = make_message(run)
    worker, consumer, _, workflow = build_worker(
        run, coordination=CoordinationStub(unavailable=True)
    )

    with pytest.raises(RunLockUnavailableError):
        await worker.process(message)

    assert workflow.execute_calls == 0
    assert consumer.committed == []


async def test_running_run_is_resumed_after_restart() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    run.start()
    message, _, _ = make_message(run)
    worker, consumer, _, workflow = build_worker(run, coordination=CoordinationStub())

    await worker.process(message)

    assert workflow.execute_calls == 1
    assert workflow.fail_interrupted_calls == 0
    assert consumer.committed == [message]


async def test_lost_redis_heartbeat_cancels_workflow_without_commit() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    coordination = CoordinationStub()
    message, _, _ = make_message(run)
    worker, consumer, _, workflow = build_worker(
        run, coordination=coordination, workflow_delay=1
    )

    task = asyncio.create_task(worker.process(message))
    await workflow.started.wait()
    coordination.unavailable = True

    with pytest.raises(RunLockLostError):
        await task

    assert workflow.cancelled
    assert consumer.committed == []


async def test_postgresql_cancellation_works_while_redis_is_unavailable() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    message, _, _ = make_message(run)
    worker, consumer, _, workflow = build_worker(
        run,
        coordination=CoordinationStub(unavailable=True),
        workflow_delay=1,
    )

    run.start()
    run.cancel()
    await worker.process(message)

    assert workflow.execute_calls == 0
    assert consumer.committed == [message]


async def test_graceful_shutdown_rewinds_after_grace_period() -> None:
    run = Run.create(agent_id=uuid4(), input={}, max_steps=10)
    message, _, _ = make_message(run)
    consumer = OneMessageConsumer(message)
    loader = RunLoaderStub(run)
    workflow = WorkflowStub(loader, delay=1)
    producer = ProducerStub()
    worker = RunWorker(
        consumer=consumer,
        publisher=RunMessagePublisher(
            producer,
            requested_topic=RUN_REQUESTED,
            events_topic="agent.run.events",
            dead_letter_topic="agent.run.requested.dlq",
        ),
        runs=loader,
        workflow=workflow,  # type: ignore[arg-type]
        shutdown_grace_seconds=0.01,
    )
    stop_event = asyncio.Event()

    task = asyncio.create_task(worker.run(stop_event))
    await workflow.started.wait()
    stop_event.set()
    await task

    assert workflow.cancelled
    assert consumer.rewound == [message]
    assert consumer.committed == []
