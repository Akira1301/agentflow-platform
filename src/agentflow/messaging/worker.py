import asyncio
import logging
from contextlib import suppress
from time import monotonic
from typing import Protocol
from uuid import UUID, uuid4

from opentelemetry.trace import SpanKind, Status, StatusCode

from agentflow.coordination.errors import (
    CoordinationUnavailableError,
    RunLockLostError,
    RunLockUnavailableError,
)
from agentflow.coordination.ports import RunCoordinationStore
from agentflow.core.middleware import correlation_id_context
from agentflow.messaging.errors import MessageSerializationError
from agentflow.messaging.failure import (
    MessageFailureDisposition,
    classify_message_failure,
)
from agentflow.messaging.ports import ConsumedMessage, MessageConsumer
from agentflow.messaging.publisher import RunMessagePublisher
from agentflow.messaging.serialization import deserialize_run_requested
from agentflow.messaging.sqlalchemy import RunLoader
from agentflow.observability.metrics import IDEMPOTENCY_CACHE_REQUESTS
from agentflow.observability.tracing import tracer
from agentflow.runs.domain.entities import TERMINAL_RUN_STATUSES, Run, RunStatus
from agentflow.workflows.errors import (
    WorkflowCancelledError,
    WorkflowClarificationRequiredError,
    WorkflowExecutionError,
    WorkflowStateError,
    WorkflowTimedOutError,
)
from agentflow.workflows.service import WorkflowExecutionService

logger = logging.getLogger(__name__)


class RunRecovery(Protocol):
    async def recover(self) -> tuple[UUID, ...]: ...


class RunWorker:
    def __init__(
        self,
        *,
        consumer: MessageConsumer,
        publisher: RunMessagePublisher,
        runs: RunLoader,
        workflow: WorkflowExecutionService,
        coordination: RunCoordinationStore | None = None,
        lock_ttl_seconds: float = 30,
        heartbeat_seconds: float = 10,
        idempotency_ttl_seconds: int = 604800,
        recovery: RunRecovery | None = None,
        recovery_interval_seconds: float = 30,
        shutdown_grace_seconds: float = 30,
    ) -> None:
        self._consumer = consumer
        self._publisher = publisher
        self._runs = runs
        self._workflow = workflow
        self._coordination = coordination
        self._lock_ttl_seconds = lock_ttl_seconds
        self._heartbeat_seconds = heartbeat_seconds
        self._idempotency_ttl_seconds = idempotency_ttl_seconds
        self._recovery = recovery
        self._recovery_interval_seconds = recovery_interval_seconds
        self._shutdown_grace_seconds = shutdown_grace_seconds

    async def run(self, stop_event: asyncio.Event) -> None:
        next_recovery = monotonic()
        while not stop_event.is_set():
            if self._recovery is not None and monotonic() >= next_recovery:
                try:
                    await self._recovery.recover()
                except Exception:
                    logger.exception("Stuck Run recovery scan failed")
                next_recovery = monotonic() + self._recovery_interval_seconds
            try:
                async with asyncio.timeout(1):
                    message = await self._consumer.getone()
            except TimeoutError:
                continue
            processing = asyncio.create_task(self.process(message))
            stopping = asyncio.create_task(stop_event.wait())
            done, _ = await asyncio.wait(
                {processing, stopping}, return_when=asyncio.FIRST_COMPLETED
            )
            if stopping in done and not processing.done():
                try:
                    async with asyncio.timeout(self._shutdown_grace_seconds):
                        await processing
                except TimeoutError:
                    processing.cancel()
                    with suppress(asyncio.CancelledError):
                        await processing
                    await self._consumer.rewind(message)
                except Exception:
                    logger.exception(
                        "Run message failed during shutdown; it will be redelivered"
                    )
                    await self._consumer.rewind(message)
                return
            stopping.cancel()
            with suppress(asyncio.CancelledError):
                await stopping
            try:
                await processing
            except Exception:
                logger.exception(
                    "Run message was not acknowledged and will be redelivered"
                )
                await self._consumer.rewind(message)
                await asyncio.sleep(1)

    async def process(self, message: ConsumedMessage) -> None:
        with tracer(__name__).start_as_current_span(
            "kafka.consume", kind=SpanKind.CONSUMER
        ) as span:
            span.set_attribute("messaging.system", "kafka")
            span.set_attribute("messaging.destination.name", message.topic)
            span.set_attribute("messaging.kafka.partition", message.partition)
            try:
                await self._process(message)
            except Exception as error:
                span.record_exception(error)
                span.set_status(Status(StatusCode.ERROR))
                raise

    async def _process(self, message: ConsumedMessage) -> None:
        try:
            envelope = deserialize_run_requested(message.value)
        except MessageSerializationError as error:
            await self._publisher.publish_dead_letter(message, error=str(error))
            await self._consumer.commit(message)
            return

        token = correlation_id_context.set(str(envelope.correlation_id))
        owner_id = uuid4()
        lock_acquired = False
        try:
            if await self._is_event_processed(envelope.event_id):
                await self._consumer.commit(message)
                return
            if await self._run_is_already_safe(envelope.payload.run_id):
                await self._mark_event_processed(envelope.event_id)
                await self._consumer.commit(message)
                return
            lock_result = await self._acquire_lock(
                envelope.payload.run_id, owner_id=owner_id
            )
            if lock_result is False:
                raise RunLockUnavailableError(
                    f"Run {envelope.payload.run_id} is being processed"
                )
            lock_acquired = lock_result is True
            try:
                await self._handle_with_heartbeat(
                    envelope.payload.run_id,
                    owner_id=owner_id,
                    lock_acquired=lock_acquired,
                    correlation_id=envelope.correlation_id,
                    causation_id=envelope.event_id,
                )
            except Exception as error:
                if classify_message_failure(error) is MessageFailureDisposition.RETRY:
                    raise
                logger.exception("Run command moved to the dead-letter topic")
                await self._publisher.publish_dead_letter(
                    message,
                    error=str(error),
                    correlation_id=envelope.correlation_id,
                    causation_id=envelope.event_id,
                )
            await self._mark_event_processed(envelope.event_id)
            await self._consumer.commit(message)
        finally:
            if lock_acquired:
                await self._release_lock(envelope.payload.run_id, owner_id=owner_id)
            correlation_id_context.reset(token)

    async def _handle_with_heartbeat(
        self,
        run_id: UUID,
        *,
        owner_id: UUID,
        lock_acquired: bool,
        correlation_id: UUID,
        causation_id: UUID,
    ) -> None:
        task = asyncio.create_task(
            self._handle_run(
                run_id,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
        )
        if self._coordination is None:
            await task
            return
        try:
            while not task.done():
                done, _ = await asyncio.wait({task}, timeout=self._heartbeat_seconds)
                if done:
                    break
                if lock_acquired:
                    await self._heartbeat(run_id, owner_id=owner_id)
                if await self._is_run_cancelled(run_id):
                    task.cancel()
                    with suppress(asyncio.CancelledError):
                        await task
                    return
            await task
        except BaseException:
            if not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            raise

    async def _heartbeat(self, run_id: UUID, *, owner_id: UUID) -> None:
        assert self._coordination is not None
        try:
            extended = await self._coordination.extend_run_lock(
                run_id,
                owner_id=owner_id,
                ttl_seconds=self._lock_ttl_seconds,
            )
        except CoordinationUnavailableError:
            raise RunLockLostError(
                f"Lock heartbeat could not be verified for run {run_id}"
            ) from None
        if not extended:
            raise RunLockLostError(f"Lock ownership was lost for run {run_id}")

    async def _is_run_cancelled(self, run_id: UUID) -> bool:
        if self._coordination is not None:
            try:
                if await self._coordination.is_cancellation_requested(run_id):
                    return True
            except CoordinationUnavailableError:
                logger.warning(
                    "Redis cancellation check unavailable; checking PostgreSQL",
                    extra={"run_id": str(run_id)},
                )
        run = await self._runs.get(run_id)
        return run is not None and run.status is RunStatus.CANCELLED

    async def _run_is_already_safe(self, run_id: UUID) -> bool:
        run = await self._runs.get(run_id)
        return run is not None and (
            run.status in TERMINAL_RUN_STATUSES
            or run.status is RunStatus.WAITING_FOR_USER
        )

    async def _is_event_processed(self, event_id: UUID) -> bool:
        if self._coordination is None:
            IDEMPOTENCY_CACHE_REQUESTS.labels(result="unavailable").inc()
            return False
        try:
            processed = await self._coordination.is_event_processed(event_id)
            IDEMPOTENCY_CACHE_REQUESTS.labels(
                result="hit" if processed else "miss"
            ).inc()
            return processed
        except CoordinationUnavailableError:
            IDEMPOTENCY_CACHE_REQUESTS.labels(result="unavailable").inc()
            logger.warning(
                "Redis idempotency check unavailable; using PostgreSQL state"
            )
            return False

    async def _mark_event_processed(self, event_id: UUID) -> None:
        if self._coordination is None:
            return
        try:
            await self._coordination.mark_event_processed(
                event_id, ttl_seconds=self._idempotency_ttl_seconds
            )
        except CoordinationUnavailableError:
            logger.warning("Redis idempotency write unavailable; command is still safe")

    async def _acquire_lock(self, run_id: UUID, *, owner_id: UUID) -> bool | None:
        if self._coordination is None:
            return None
        try:
            return await self._coordination.acquire_run_lock(
                run_id,
                owner_id=owner_id,
                ttl_seconds=self._lock_ttl_seconds,
            )
        except CoordinationUnavailableError:
            logger.warning(
                "Redis lock unavailable; deferring run for safe redelivery",
                extra={"run_id": str(run_id)},
            )
            raise RunLockUnavailableError(
                f"Run lock could not be verified for run {run_id}"
            ) from None

    async def _release_lock(self, run_id: UUID, *, owner_id: UUID) -> None:
        assert self._coordination is not None
        try:
            await self._coordination.release_run_lock(run_id, owner_id=owner_id)
        except CoordinationUnavailableError:
            logger.warning(
                "Redis lock release unavailable; lock will expire",
                extra={"run_id": str(run_id)},
            )

    async def _handle_run(
        self,
        run_id: UUID,
        *,
        correlation_id: UUID,
        causation_id: UUID,
    ) -> None:
        run = await self._runs.get(run_id)
        if run is None:
            raise ValueError(f"Run {run_id} was not found")

        if (
            run.status in TERMINAL_RUN_STATUSES
            or run.status is RunStatus.WAITING_FOR_USER
        ):
            return

        if run.status is RunStatus.QUEUED:
            await self._workflow.mark_running(
                run_id,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
        elif run.status is not RunStatus.RUNNING:
            raise ValueError(f"Run {run_id} cannot be processed from {run.status}")

        try:
            await self._workflow.execute(
                run_id,
                start_run=False,
                correlation_id=correlation_id,
                causation_id=causation_id,
            )
        except (
            WorkflowClarificationRequiredError,
            WorkflowCancelledError,
            WorkflowExecutionError,
            WorkflowStateError,
            WorkflowTimedOutError,
        ):
            pass

        run = await self._get_run(run_id)
        if (
            run.status not in TERMINAL_RUN_STATUSES
            and run.status is not RunStatus.WAITING_FOR_USER
        ):
            raise ValueError(f"Run {run_id} did not reach a safe status")

    async def _get_run(self, run_id: UUID) -> Run:
        run = await self._runs.get(run_id)
        if run is None:
            raise ValueError(f"Run {run_id} was not found")
        return run
