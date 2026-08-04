from uuid import uuid4

import pytest

from agentflow.messaging.contracts import (
    RUN_REQUESTED,
    MessageEnvelope,
    RunRequestedPayload,
)
from agentflow.messaging.errors import MessageSerializationError
from agentflow.messaging.serialization import (
    deserialize_run_requested,
    serialize_message,
)


def test_run_requested_round_trip_preserves_envelope() -> None:
    message = MessageEnvelope[RunRequestedPayload](
        message_type=RUN_REQUESTED,
        correlation_id=uuid4(),
        causation_id=uuid4(),
        payload=RunRequestedPayload(run_id=uuid4(), agent_id=uuid4()),
    )

    restored = deserialize_run_requested(serialize_message(message))

    assert restored == message
    assert restored.schema_version == 1


@pytest.mark.parametrize(
    "value",
    [
        b"not-json",
        b'{"schema_version":2}',
        (
            b'{"schema_version":1,"event_id":"00000000-0000-0000-0000-000000000001",'
            b'"message_type":"other","correlation_id":'
            b'"00000000-0000-0000-0000-000000000002","occurred_at":'
            b'"2026-01-01T00:00:00Z","payload":{"run_id":'
            b'"00000000-0000-0000-0000-000000000003","agent_id":'
            b'"00000000-0000-0000-0000-000000000004"}}'
        ),
    ],
)
def test_invalid_or_unsupported_message_is_rejected(value: bytes) -> None:
    with pytest.raises(MessageSerializationError):
        deserialize_run_requested(value)
