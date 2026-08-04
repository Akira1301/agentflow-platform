from agentflow.coordination.errors import RunLockUnavailableError
from agentflow.messaging.failure import (
    MessageFailureDisposition,
    classify_message_failure,
)
from agentflow.tools.exceptions import ToolExecutionError, ToolTransientError


def test_message_failure_classification_is_fail_safe() -> None:
    assert (
        classify_message_failure(ValueError("bad command"))
        is MessageFailureDisposition.DEAD_LETTER
    )
    assert (
        classify_message_failure(RunLockUnavailableError("busy"))
        is MessageFailureDisposition.RETRY
    )
    assert (
        classify_message_failure(RuntimeError("unknown infrastructure failure"))
        is MessageFailureDisposition.RETRY
    )


def test_message_failure_classification_honours_retryable_contract() -> None:
    assert (
        classify_message_failure(ToolExecutionError("invalid tool request"))
        is MessageFailureDisposition.DEAD_LETTER
    )
    assert (
        classify_message_failure(ToolTransientError("tool unavailable"))
        is MessageFailureDisposition.RETRY
    )
