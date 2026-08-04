from pydantic import ValidationError

from agentflow.messaging.contracts import (
    RUN_REQUESTED,
    MessageEnvelope,
    RunRequestedPayload,
)
from agentflow.messaging.errors import MessageSerializationError


def serialize_message(message: MessageEnvelope) -> bytes:
    return message.model_dump_json().encode("utf-8")


def deserialize_run_requested(
    value: bytes,
) -> MessageEnvelope[RunRequestedPayload]:
    try:
        message = MessageEnvelope[RunRequestedPayload].model_validate_json(value)
    except (ValidationError, ValueError) as error:
        raise MessageSerializationError(
            "Invalid agent.run.requested message"
        ) from error
    if message.message_type != RUN_REQUESTED:
        raise MessageSerializationError(
            f"Unexpected message type: {message.message_type}"
        )
    return message
