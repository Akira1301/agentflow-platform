import asyncio
import random
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import StrEnum
from time import monotonic
from typing import TypeVar

ResultT = TypeVar("ResultT")


class FailureClass(StrEnum):
    RETRYABLE = "retryable"
    NON_RETRYABLE = "non_retryable"


def classify_failure(error: BaseException) -> FailureClass:
    retryable = getattr(error, "retryable", None)
    if retryable is True:
        return FailureClass.RETRYABLE
    if retryable is False:
        return FailureClass.NON_RETRYABLE
    if isinstance(error, (TimeoutError, ConnectionError, OSError)):
        return FailureClass.RETRYABLE
    return FailureClass.NON_RETRYABLE


class CircuitOpenError(Exception):
    retryable = True


class CircuitState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class AsyncCircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int,
        reset_timeout_seconds: float,
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be positive")
        if reset_timeout_seconds <= 0:
            raise ValueError("reset_timeout_seconds must be positive")
        self._failure_threshold = failure_threshold
        self._reset_timeout_seconds = reset_timeout_seconds
        self._clock = clock
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._opened_at: float | None = None
        self._half_open_call_active = False
        self._lock = asyncio.Lock()

    @property
    def state(self) -> CircuitState:
        return self._state

    async def before_call(self) -> None:
        async with self._lock:
            if self._state is CircuitState.OPEN:
                assert self._opened_at is not None
                if self._clock() - self._opened_at < self._reset_timeout_seconds:
                    raise CircuitOpenError("Circuit breaker is open")
                self._state = CircuitState.HALF_OPEN
                self._half_open_call_active = False
            if self._state is CircuitState.HALF_OPEN:
                if self._half_open_call_active:
                    raise CircuitOpenError("Circuit breaker probe is already running")
                self._half_open_call_active = True

    async def record_success(self) -> None:
        async with self._lock:
            self._state = CircuitState.CLOSED
            self._failure_count = 0
            self._opened_at = None
            self._half_open_call_active = False

    async def record_failure(self, *, retryable: bool) -> None:
        async with self._lock:
            self._half_open_call_active = False
            if not retryable:
                return
            self._failure_count += 1
            if (
                self._state is CircuitState.HALF_OPEN
                or self._failure_count >= self._failure_threshold
            ):
                self._state = CircuitState.OPEN
                self._opened_at = self._clock()


@dataclass(frozen=True, slots=True)
class RetryPolicy:
    max_retries: int
    base_delay_seconds: float
    max_delay_seconds: float
    jitter_ratio: float = 0.2
    on_retry: Callable[[], None] | None = None

    def __post_init__(self) -> None:
        if self.max_retries < 0:
            raise ValueError("max_retries must not be negative")
        if self.base_delay_seconds < 0 or self.max_delay_seconds < 0:
            raise ValueError("retry delays must not be negative")
        if self.max_delay_seconds < self.base_delay_seconds:
            raise ValueError("max retry delay must be at least the base delay")
        if not 0 <= self.jitter_ratio <= 1:
            raise ValueError("jitter_ratio must be between zero and one")

    def delay(self, retry_number: int, *, random_value: float | None = None) -> float:
        delay = min(
            self.base_delay_seconds * (2 ** max(0, retry_number - 1)),
            self.max_delay_seconds,
        )
        if delay == 0 or self.jitter_ratio == 0:
            return delay
        value = random.random() if random_value is None else random_value
        factor = 1 - self.jitter_ratio + (2 * self.jitter_ratio * value)
        return min(delay * factor, self.max_delay_seconds)

    async def execute(
        self,
        operation: Callable[[], Awaitable[ResultT]],
        *,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    ) -> ResultT:
        for attempt in range(self.max_retries + 1):
            try:
                return await operation()
            except Exception as error:
                if (
                    classify_failure(error) is FailureClass.NON_RETRYABLE
                    or attempt >= self.max_retries
                ):
                    raise
                if self.on_retry is not None:
                    self.on_retry()
                await sleep(self.delay(attempt + 1))
        raise AssertionError("Retry loop exited unexpectedly")
