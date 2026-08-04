from uuid import UUID, uuid4

from agentflow.messaging.contracts import (
    RUN_CANCELLED,
    RUN_COMPLETED,
    RUN_DEAD_LETTERED,
    RUN_FAILED,
    RUN_REQUESTED,
    RUN_STARTED,
    RUN_TIMED_OUT,
    RUN_WAITING_FOR_USER,
    DeadLetterPayload,
    MessageEnvelope,
    RunEventPayload,
    RunRequestedPayload,
)
from agentflow.messaging.ports import ConsumedMessage, MessageProducer
from agentflow.messaging.serialization import serialize_message
from agentflow.runs.domain.entities import Run, RunStatus


class RunMessagePublisher:
    def __init__(
        self,
        producer: MessageProducer,
        *,
        requested_topic: str,
        events_topic: str,
        dead_letter_topic: str,
    ) -> None:
        self._producer = producer
        self._requested_topic = requested_topic
        self._events_topic = events_topic
        self._dead_letter_topic = dead_letter_topic

    async def publish_requested(self, run: Run, *, correlation_id: UUID) -> UUID:
        message = MessageEnvelope[RunRequestedPayload](
            message_type=RUN_REQUESTED,
            correlation_id=correlation_id,
            payload=RunRequestedPayload(run_id=run.id, agent_id=run.agent_id),
        )
        await self._publish(self._requested_topic, run.id, message)
        return message.event_id

    async def publish_run_event(
        self,
        run: Run,
        *,
        correlation_id: UUID,
        causation_id: UUID,
    ) -> UUID:
        message_type = message_type_for_status(run.status)
        message = MessageEnvelope[RunEventPayload](
            message_type=message_type,
            correlation_id=correlation_id,
            causation_id=causation_id,
            payload=RunEventPayload(
                run_id=run.id,
                agent_id=run.agent_id,
                status=run.status,
                current_step=run.current_step,
                result=run.result,
                error=run.error,
            ),
        )
        await self._publish(self._events_topic, run.id, message)
        return message.event_id

    async def publish_dead_letter(
        self,
        message: ConsumedMessage,
        *,
        error: str,
        correlation_id: UUID | None = None,
        causation_id: UUID | None = None,
    ) -> UUID:
        envelope = MessageEnvelope[DeadLetterPayload](
            message_type=RUN_DEAD_LETTERED,
            correlation_id=correlation_id or uuid4(),
            causation_id=causation_id,
            payload=DeadLetterPayload(
                source_topic=message.topic,
                source_partition=message.partition,
                source_offset=message.offset,
                raw_message=message.value.decode("utf-8", errors="replace"),
                error=error,
            ),
        )
        key = message.key or str(envelope.event_id).encode()
        await self._producer.publish(
            self._dead_letter_topic,
            key=key,
            value=serialize_message(envelope),
        )
        return envelope.event_id

    async def _publish(
        self, topic: str, run_id: UUID, message: MessageEnvelope
    ) -> None:
        await self._producer.publish(
            topic,
            key=str(run_id).encode(),
            value=serialize_message(message),
        )


def message_type_for_status(status: RunStatus) -> str:
    mapping = {
        RunStatus.RUNNING: RUN_STARTED,
        RunStatus.COMPLETED: RUN_COMPLETED,
        RunStatus.FAILED: RUN_FAILED,
        RunStatus.TIMED_OUT: RUN_TIMED_OUT,
        RunStatus.CANCELLED: RUN_CANCELLED,
        RunStatus.WAITING_FOR_USER: RUN_WAITING_FOR_USER,
    }
    try:
        return mapping[status]
    except KeyError as error:
        raise ValueError(f"Run status {status} cannot be published") from error
