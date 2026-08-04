import asyncio
import logging

from pydantic import ValidationError

from agentflow.analytics.events import (
    ANALYTICS_WORKFLOW_STEP_COMPLETED,
    WorkflowStepCompletedEvent,
)
from agentflow.messaging.contracts import (
    RUN_CANCELLED,
    RUN_COMPLETED,
    RUN_FAILED,
    RUN_REQUESTED,
    RUN_STARTED,
    RUN_TIMED_OUT,
    RUN_WAITING_FOR_USER,
    MessageEnvelope,
    RunEventPayload,
    RunRequestedPayload,
)
from agentflow.messaging.errors import OutboxClaimLostError
from agentflow.messaging.outbox import OutboxEvent, OutboxStore
from agentflow.messaging.ports import MessageProducer
from agentflow.messaging.serialization import serialize_message
from agentflow.observability.metrics import OUTBOX_PENDING, RETRIES

logger = logging.getLogger(__name__)

RUN_EVENT_TYPES = {
    RUN_STARTED,
    RUN_COMPLETED,
    RUN_FAILED,
    RUN_TIMED_OUT,
    RUN_CANCELLED,
    RUN_WAITING_FOR_USER,
}


class OutboxPublisher:
    def __init__(
        self,
        *,
        store: OutboxStore,
        producer: MessageProducer,
        requested_topic: str,
        events_topic: str,
        analytics_topic: str,
        batch_size: int,
        poll_interval_seconds: float,
        retry_base_delay_seconds: float,
        retry_max_delay_seconds: float,
        lock_timeout_seconds: float,
    ) -> None:
        self._store = store
        self._producer = producer
        self._requested_topic = requested_topic
        self._events_topic = events_topic
        self._analytics_topic = analytics_topic
        self._batch_size = batch_size
        self._poll_interval_seconds = poll_interval_seconds
        self._retry_base_delay_seconds = retry_base_delay_seconds
        self._retry_max_delay_seconds = retry_max_delay_seconds
        self._lock_timeout_seconds = lock_timeout_seconds

    async def run(self, stop_event: asyncio.Event) -> None:
        while not stop_event.is_set():
            try:
                published = await self.publish_batch()
            except Exception:
                logger.exception("Outbox polling failed")
                published = 0
            if published == 0:
                try:
                    await asyncio.wait_for(
                        stop_event.wait(), timeout=self._poll_interval_seconds
                    )
                except TimeoutError:
                    pass

    async def publish_batch(self) -> int:
        OUTBOX_PENDING.set(await self._store.pending_count())
        events = await self._store.claim_batch(
            batch_size=self._batch_size,
            lock_timeout_seconds=self._lock_timeout_seconds,
        )
        published = 0
        for event in events:
            try:
                event = await self._store.refresh_claim(event)
            except OutboxClaimLostError:
                logger.warning(
                    "Outbox event no longer belongs to this publisher",
                    extra={"outbox_event_id": str(event.id)},
                )
                continue
            try:
                topic, value = _serialize_event(
                    event,
                    requested_topic=self._requested_topic,
                    events_topic=self._events_topic,
                    analytics_topic=self._analytics_topic,
                )
            except (ValueError, ValidationError) as error:
                logger.error(
                    "Outbox event is permanently invalid",
                    extra={
                        "outbox_event_id": str(event.id),
                        "event_type": event.event_type,
                        "error_type": type(error).__name__,
                    },
                )
                try:
                    await self._store.mark_failed(event, error=str(error))
                except OutboxClaimLostError:
                    logger.warning(
                        "Invalid outbox event no longer belongs to this publisher",
                        extra={"outbox_event_id": str(event.id)},
                    )
                continue
            try:
                await self._producer.publish(
                    topic,
                    key=str(event.aggregate_id).encode(),
                    value=value,
                )
            except Exception as error:
                logger.warning(
                    "Outbox event publication failed",
                    extra={
                        "outbox_event_id": str(event.id),
                        "event_type": event.event_type,
                        "retry_count": event.retry_count + 1,
                    },
                )
                try:
                    await self._store.schedule_retry(
                        event,
                        error=str(error),
                        base_delay_seconds=self._retry_base_delay_seconds,
                        max_delay_seconds=self._retry_max_delay_seconds,
                    )
                    RETRIES.labels(component="outbox").inc()
                except OutboxClaimLostError:
                    logger.warning(
                        "Failed outbox event no longer belongs to this publisher",
                        extra={"outbox_event_id": str(event.id)},
                    )
                continue
            try:
                await self._store.mark_published(event)
            except OutboxClaimLostError:
                logger.warning(
                    "Outbox event was published after its claim expired",
                    extra={"outbox_event_id": str(event.id)},
                )
                continue
            published += 1
        return published


def _serialize_event(
    event: OutboxEvent,
    *,
    requested_topic: str,
    events_topic: str,
    analytics_topic: str,
) -> tuple[str, bytes]:
    common = {
        "schema_version": event.schema_version,
        "event_id": event.id,
        "message_type": event.event_type,
        "correlation_id": event.correlation_id,
        "causation_id": event.causation_id,
        "occurred_at": event.created_at,
    }
    if event.event_type == RUN_REQUESTED:
        envelope = MessageEnvelope[RunRequestedPayload](
            **common,
            payload=RunRequestedPayload.model_validate(event.payload),
        )
        return requested_topic, serialize_message(envelope)
    if event.event_type in RUN_EVENT_TYPES:
        envelope = MessageEnvelope[RunEventPayload](
            **common,
            payload=RunEventPayload.model_validate(event.payload),
        )
        return events_topic, serialize_message(envelope)
    if event.event_type == ANALYTICS_WORKFLOW_STEP_COMPLETED:
        message = WorkflowStepCompletedEvent(
            event_id=event.id,
            created_at=event.created_at,
            **event.payload,
        )
        return analytics_topic, message.model_dump_json().encode()
    raise ValueError(f"Unsupported outbox event type: {event.event_type}")
