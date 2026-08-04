import pytest

from agentflow.core.reliability import (
    AsyncCircuitBreaker,
    CircuitOpenError,
    CircuitState,
    FailureClass,
    RetryPolicy,
    classify_failure,
)
from agentflow.llm.exceptions import LLMConnectionError, LLMResponseError


def test_failure_classification_and_jittered_backoff() -> None:
    assert classify_failure(LLMConnectionError()) is FailureClass.RETRYABLE
    assert classify_failure(LLMResponseError("invalid")) is FailureClass.NON_RETRYABLE
    policy = RetryPolicy(
        max_retries=3,
        base_delay_seconds=2,
        max_delay_seconds=5,
        jitter_ratio=0.25,
    )

    assert policy.delay(1, random_value=0) == 1.5
    assert policy.delay(2, random_value=0.5) == 4
    assert policy.delay(3, random_value=1) == 5


async def test_circuit_breaker_opens_and_allows_half_open_probe() -> None:
    now = 0.0
    breaker = AsyncCircuitBreaker(
        failure_threshold=2,
        reset_timeout_seconds=10,
        clock=lambda: now,
    )
    await breaker.before_call()
    await breaker.record_failure(retryable=True)
    await breaker.before_call()
    await breaker.record_failure(retryable=True)

    assert breaker.state is CircuitState.OPEN
    with pytest.raises(CircuitOpenError):
        await breaker.before_call()

    now = 11
    await breaker.before_call()
    assert breaker.state is CircuitState.HALF_OPEN
    await breaker.record_success()
    assert breaker.state is CircuitState.CLOSED


async def test_retry_policy_reports_each_retry_attempt() -> None:
    attempts = 0
    reported_retries = 0

    async def operation() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise LLMConnectionError()
        return "ok"

    def on_retry() -> None:
        nonlocal reported_retries
        reported_retries += 1

    policy = RetryPolicy(
        max_retries=2,
        base_delay_seconds=0,
        max_delay_seconds=0,
        on_retry=on_retry,
    )

    assert await policy.execute(operation) == "ok"
    assert attempts == 3
    assert reported_retries == 2
