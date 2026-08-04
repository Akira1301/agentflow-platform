import os
from collections.abc import AsyncIterator

import pytest

from agentflow.agents.domain.entity import Agent
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.agents.infrastructure.repository import SqlAlchemyAgentRepository
from agentflow.infrastructure.database.connection import Database
from agentflow.runs.domain.entities import Run
from agentflow.runs.events import RunStreamEvent, RunStreamEventType
from agentflow.runs.infrastructure.event_models import RunStreamEventModel
from agentflow.runs.infrastructure.event_repository import (
    SqlAlchemyRunStreamEventRepository,
    SqlAlchemyRunStreamEventStore,
)
from agentflow.runs.infrastructure.models import RunModel
from agentflow.runs.infrastructure.repositories import SqlAlchemyRunRepository

pytestmark = pytest.mark.integration


@pytest.fixture
async def stream_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")
    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(RunStreamEventModel.__table__.drop, checkfirst=True)
        await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.create)
        await connection.run_sync(RunModel.__table__.create)
        await connection.run_sync(RunStreamEventModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(
                RunStreamEventModel.__table__.drop, checkfirst=True
            )
            await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
            await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await database.close()


async def test_persisted_stream_events_are_ordered_and_replayable(
    stream_database: Database,
) -> None:
    agent = Agent.create(
        name="SSE agent",
        description="",
        system_prompt="Answer safely",
        model="mock",
        temperature=0,
        max_steps=5,
        timeout_seconds=30,
    )
    agent.activate()
    run = Run.create(agent_id=agent.id, input={}, max_steps=5)
    async with stream_database.session_factory() as session:
        await SqlAlchemyAgentRepository(session).add(agent)
        await SqlAlchemyRunRepository(session).add(run)
        repository = SqlAlchemyRunStreamEventRepository(session)
        await repository.add(
            RunStreamEvent.create(
                run_id=run.id,
                event_type=RunStreamEventType.RUN_STARTED,
                payload={"status": "running"},
            )
        )
        await repository.add(
            RunStreamEvent.create(
                run_id=run.id,
                event_type=RunStreamEventType.RUN_COMPLETED,
                payload={"status": "completed"},
            )
        )
        await session.commit()

    store = SqlAlchemyRunStreamEventStore(stream_database.session_factory)
    all_events = await store.list_after(run.id, after_id=0, limit=10)
    replay = await store.list_after(run.id, after_id=all_events[0].id or 0, limit=10)

    assert await store.run_exists(run.id)
    assert [item.event_type for item in all_events] == [
        RunStreamEventType.RUN_STARTED,
        RunStreamEventType.RUN_COMPLETED,
    ]
    assert [item.event_type for item in replay] == [RunStreamEventType.RUN_COMPLETED]
