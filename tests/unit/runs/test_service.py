from uuid import uuid4

from agentflow.coordination.errors import CoordinationUnavailableError
from agentflow.messaging.contracts import RUN_REQUESTED
from agentflow.runs.application.service import RunService
from agentflow.runs.domain.repository import AgentRunConfiguration
from tests.runs_fakes import InMemoryRunUnitOfWork


class CancellationSpy:
    def __init__(self, *, unavailable: bool = False) -> None:
        self.unavailable = unavailable
        self.calls: list[tuple[object, int]] = []

    async def request_cancellation(self, run_id, *, ttl_seconds: int) -> None:
        if self.unavailable:
            raise CoordinationUnavailableError("offline")
        self.calls.append((run_id, ttl_seconds))


async def test_create_saves_run_and_requested_event_in_unit_of_work() -> None:
    unit_of_work = InMemoryRunUnitOfWork()
    agent_id = uuid4()
    correlation_id = uuid4()
    unit_of_work.agent_configurations.items[agent_id] = AgentRunConfiguration(
        is_active=True, max_steps=8
    )
    service = RunService(unit_of_work, correlation_id=correlation_id)

    run = await service.create(agent_id=agent_id, input={"question": "hello"})

    assert await unit_of_work.runs.get(run.id) is not None
    event = unit_of_work.outbox.items[0]
    assert event.event_type == RUN_REQUESTED
    assert event.aggregate_id == run.id
    assert event.correlation_id == correlation_id
    assert event.payload["run_id"] == str(run.id)


async def test_cancel_sets_best_effort_redis_flag_after_database_update() -> None:
    unit_of_work = InMemoryRunUnitOfWork()
    agent_id = uuid4()
    unit_of_work.agent_configurations.items[agent_id] = AgentRunConfiguration(
        is_active=True, max_steps=8
    )
    coordination = CancellationSpy()
    service = RunService(
        unit_of_work,
        coordination=coordination,  # type: ignore[arg-type]
        cancellation_ttl_seconds=123,
    )
    run = await service.create(agent_id=agent_id, input={})

    cancelled = await service.cancel(run.id, expected_version=run.version)

    assert cancelled.status.value == "cancelled"
    assert coordination.calls == [(run.id, 123)]


async def test_cancel_succeeds_when_redis_is_unavailable() -> None:
    unit_of_work = InMemoryRunUnitOfWork()
    agent_id = uuid4()
    unit_of_work.agent_configurations.items[agent_id] = AgentRunConfiguration(
        is_active=True, max_steps=8
    )
    service = RunService(
        unit_of_work,
        coordination=CancellationSpy(unavailable=True),  # type: ignore[arg-type]
    )
    run = await service.create(agent_id=agent_id, input={})

    cancelled = await service.cancel(run.id, expected_version=run.version)

    assert cancelled.status.value == "cancelled"
