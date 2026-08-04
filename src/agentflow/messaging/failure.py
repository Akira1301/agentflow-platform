from enum import StrEnum

from agentflow.coordination.errors import (
    CoordinationUnavailableError,
    RunLockLostError,
    RunLockUnavailableError,
)
from agentflow.messaging.errors import MessagePublishError


class MessageFailureDisposition(StrEnum):
    RETRY = "retry"
    DEAD_LETTER = "dead_letter"


def classify_message_failure(error: Exception) -> MessageFailureDisposition:
    if isinstance(
        error,
        (
            CoordinationUnavailableError,
            RunLockLostError,
            RunLockUnavailableError,
            MessagePublishError,
            TimeoutError,
            ConnectionError,
            OSError,
        ),
    ):
        return MessageFailureDisposition.RETRY
    retryable = getattr(error, "retryable", None)
    if retryable is True:
        return MessageFailureDisposition.RETRY
    if retryable is False or isinstance(error, ValueError):
        return MessageFailureDisposition.DEAD_LETTER
    # Unknown processing failures are retried to avoid acknowledging data loss.
    return MessageFailureDisposition.RETRY
