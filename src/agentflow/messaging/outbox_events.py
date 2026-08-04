from uuid import UUID

from agentflow.analytics.events import (
    ANALYTICS_WORKFLOW_STEP_COMPLETED,
    WorkflowStepCompletedEvent,
)
from agentflow.messaging.contracts import (
    RUN_REQUESTED,
    SCHEMA_VERSION,
    RunEventPayload,
    RunRequestedPayload,
)
from agentflow.messaging.outbox import OutboxEvent
from agentflow.messaging.publisher import message_type_for_status
from agentflow.runs.domain.entities import Run, RunStep


def run_requested_event(run: Run, *, correlation_id: UUID) -> OutboxEvent:
    payload = RunRequestedPayload(run_id=run.id, agent_id=run.agent_id)
    return OutboxEvent.create(
        aggregate_type="Run",
        aggregate_id=run.id,
        event_type=RUN_REQUESTED,
        payload=payload.model_dump(mode="json"),
        correlation_id=correlation_id,
        schema_version=SCHEMA_VERSION,
    )


def run_status_event(
    run: Run,
    *,
    correlation_id: UUID,
    causation_id: UUID | None,
) -> OutboxEvent:
    payload = RunEventPayload(
        run_id=run.id,
        agent_id=run.agent_id,
        status=run.status,
        current_step=run.current_step,
        result=run.result,
        error=run.error,
        duration_ms=_run_duration_ms(run),
    )
    return OutboxEvent.create(
        aggregate_type="Run",
        aggregate_id=run.id,
        event_type=message_type_for_status(run.status),
        payload=payload.model_dump(mode="json"),
        correlation_id=correlation_id,
        causation_id=causation_id,
        schema_version=SCHEMA_VERSION,
    )


def workflow_step_completed_event(
    step: RunStep,
    *,
    agent_id: UUID,
    correlation_id: UUID,
) -> OutboxEvent:
    if step.started_at is None or step.finished_at is None:
        raise ValueError("Completed workflow step must have timestamps")
    payload = WorkflowStepCompletedEvent(
        run_id=step.run_id,
        agent_id=agent_id,
        node_name=step.node_name,
        sequence_number=step.sequence_number,
        duration_ms=(step.finished_at - step.started_at).total_seconds() * 1000,
    )
    return OutboxEvent.create(
        aggregate_type="RunStep",
        aggregate_id=step.id,
        event_type=ANALYTICS_WORKFLOW_STEP_COMPLETED,
        payload=payload.model_dump(mode="json", exclude={"event_id", "created_at"}),
        correlation_id=correlation_id,
        schema_version=SCHEMA_VERSION,
    )


def _run_duration_ms(run: Run) -> float | None:
    if run.started_at is None or run.finished_at is None:
        return None
    return (run.finished_at - run.started_at).total_seconds() * 1000
