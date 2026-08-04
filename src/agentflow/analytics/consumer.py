import asyncio
import logging

from opentelemetry.trace import SpanKind
from pydantic import ValidationError

from agentflow.analytics.events import (
    AnalyticsEvent,
    RunAnalyticsEvent,
    telemetry_event_adapter,
)
from agentflow.analytics.ports import AnalyticsStore
from agentflow.messaging.contracts import (
    RUN_COMPLETED,
    RUN_FAILED,
    MessageEnvelope,
    RunEventPayload,
)
from agentflow.messaging.ports import ConsumedMessage, MessageConsumer
from agentflow.observability.tracing import tracer

logger = logging.getLogger(__name__)


class AnalyticsConsumer:
    def __init__(
        self,
        *,
        consumer: MessageConsumer,
        store: AnalyticsStore,
        batch_size: int = 100,
        batch_wait_seconds: float = 1,
        max_retries: int = 3,
        retry_base_delay_seconds: float = 0.5,
    ) -> None:
        self._consumer = consumer
        self._store = store
        self._batch_size = batch_size
        self._batch_wait_seconds = batch_wait_seconds
        self._max_retries = max_retries
        self._retry_base_delay_seconds = retry_base_delay_seconds

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                async with asyncio.timeout(1):
                    first = await self._consumer.getone()
            except TimeoutError:
                continue
            await self._process_batch(first)

    async def _process_batch(self, first: ConsumedMessage) -> None:
        with tracer(__name__).start_as_current_span(
            "kafka.consume.analytics", kind=SpanKind.CONSUMER
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", first.topic)
            await self._consume_batch(first)

    async def _consume_batch(self, first: ConsumedMessage) -> None:
        messages = [first]
        deadline = asyncio.get_running_loop().time() + self._batch_wait_seconds
        while len(messages) < self._batch_size:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                break
            try:
                async with asyncio.timeout(remaining):
                    messages.append(await self._consumer.getone())
            except TimeoutError:
                break

        events: list[AnalyticsEvent] = []
        for message in messages:
            try:
                events.append(_deserialize(message.value))
            except (ValidationError, ValueError):
                logger.exception("Invalid analytics event was skipped")

        if events:
            await self._insert_with_retry(events)
        for message in messages:
            await self._consumer.commit(message)

    async def _insert_with_retry(self, events: list[AnalyticsEvent]) -> None:
        for attempt in range(self._max_retries + 1):
            try:
                await self._store.insert(events)
                return
            except Exception:
                if attempt >= self._max_retries:
                    raise
                logger.warning(
                    "Analytics batch insert failed; retrying",
                    extra={"attempt": attempt + 1, "batch_size": len(events)},
                )
                await asyncio.sleep(self._retry_base_delay_seconds * (2**attempt))


def _deserialize(value: bytes) -> AnalyticsEvent:
    raw = value.decode()
    try:
        envelope = MessageEnvelope[RunEventPayload].model_validate_json(raw)
    except ValidationError:
        return telemetry_event_adapter.validate_json(raw)
    if envelope.message_type not in {RUN_COMPLETED, RUN_FAILED}:
        raise ValueError("Run event is not analytics-relevant")
    return RunAnalyticsEvent(
        event_id=envelope.event_id,
        created_at=envelope.occurred_at,
        run_id=envelope.payload.run_id,
        agent_id=envelope.payload.agent_id,
        status="completed" if envelope.message_type == RUN_COMPLETED else "failed",
        duration_ms=envelope.payload.duration_ms or 0,
        step_count=envelope.payload.current_step,
    )
