from uuid import uuid4

from agentflow.analytics.consumer import AnalyticsConsumer
from agentflow.analytics.events import LLMCallEvent
from agentflow.messaging.ports import ConsumedMessage


class ConsumerStub:
    def __init__(self) -> None:
        self.committed: list[ConsumedMessage] = []

    async def commit(self, message: ConsumedMessage) -> None:
        self.committed.append(message)

    async def getone(self) -> ConsumedMessage:
        raise AssertionError("batch size is one")


class StoreStub:
    def __init__(self) -> None:
        self.attempts = 0
        self.events = []

    async def insert(self, events) -> None:
        self.attempts += 1
        if self.attempts < 3:
            raise OSError("temporary")
        self.events.extend(events)


async def test_consumer_retries_batch_before_committing_offset() -> None:
    event = LLMCallEvent(
        run_id=uuid4(),
        agent_id=uuid4(),
        provider="mock",
        model="mock-model",
        duration_ms=10,
        status="completed",
    )
    message = ConsumedMessage(
        topic="analytics",
        partition=0,
        offset=1,
        key=None,
        value=event.model_dump_json().encode(),
    )
    consumer = ConsumerStub()
    store = StoreStub()
    service = AnalyticsConsumer(
        consumer=consumer,  # type: ignore[arg-type]
        store=store,  # type: ignore[arg-type]
        batch_size=1,
        max_retries=2,
        retry_base_delay_seconds=0,
    )

    await service._process_batch(message)

    assert store.attempts == 3
    assert store.events[0].event_id == event.event_id
    assert consumer.committed == [message]
