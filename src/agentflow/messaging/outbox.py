from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from typing import Any, Protocol
from uuid import UUID, uuid4


class OutboxStatus(StrEnum):
    PENDING = "pending"
    PROCESSING = "processing"
    PUBLISHED = "published"
    FAILED = "failed"


@dataclass(slots=True)
class OutboxEvent:
    id: UUID
    aggregate_type: str
    aggregate_id: UUID
    event_type: str
    payload: dict[str, Any]
    correlation_id: UUID
    causation_id: UUID | None
    schema_version: int
    status: OutboxStatus
    created_at: datetime
    published_at: datetime | None
    retry_count: int
    last_error: str | None
    available_at: datetime
    locked_at: datetime | None

    @classmethod
    def create(
        cls,
        *,
        aggregate_type: str,
        aggregate_id: UUID,
        event_type: str,
        payload: dict[str, Any],
        correlation_id: UUID,
        causation_id: UUID | None = None,
        schema_version: int = 1,
    ) -> "OutboxEvent":
        now = datetime.now(UTC)
        return cls(
            id=uuid4(),
            aggregate_type=aggregate_type,
            aggregate_id=aggregate_id,
            event_type=event_type,
            payload=payload,
            correlation_id=correlation_id,
            causation_id=causation_id,
            schema_version=schema_version,
            status=OutboxStatus.PENDING,
            created_at=now,
            published_at=None,
            retry_count=0,
            last_error=None,
            available_at=now,
            locked_at=None,
        )

    def claim(self, *, now: datetime) -> None:
        self.status = OutboxStatus.PROCESSING
        self.locked_at = now

    def mark_published(self, *, now: datetime) -> None:
        self.status = OutboxStatus.PUBLISHED
        self.published_at = now
        self.locked_at = None
        self.last_error = None

    def schedule_retry(
        self,
        *,
        error: str,
        now: datetime,
        base_delay_seconds: float,
        max_delay_seconds: float,
    ) -> None:
        self.retry_count += 1
        delay = min(
            base_delay_seconds * (2 ** (self.retry_count - 1)), max_delay_seconds
        )
        self.status = OutboxStatus.PENDING
        self.available_at = now + timedelta(seconds=delay)
        self.locked_at = None
        self.last_error = error

    def mark_failed(self, *, error: str) -> None:
        self.status = OutboxStatus.FAILED
        self.locked_at = None
        self.last_error = error


class OutboxRepository(Protocol):
    async def add(self, event: OutboxEvent) -> None: ...


class OutboxStore(Protocol):
    async def pending_count(self) -> int: ...

    async def claim_batch(
        self, *, batch_size: int, lock_timeout_seconds: float
    ) -> Sequence[OutboxEvent]: ...

    async def mark_published(self, event: OutboxEvent) -> None: ...

    async def refresh_claim(self, event: OutboxEvent) -> OutboxEvent: ...

    async def schedule_retry(
        self,
        event: OutboxEvent,
        *,
        error: str,
        base_delay_seconds: float,
        max_delay_seconds: float,
    ) -> None: ...

    async def mark_failed(self, event: OutboxEvent, *, error: str) -> None: ...
