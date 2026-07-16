import os
from collections.abc import AsyncIterator

import pytest

from agentflow.agents.domain.entity import Agent
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.agents.infrastructure.repository import SqlAlchemyAgentRepository
from agentflow.infrastructure.database.connection import Database
from agentflow.runs.domain.entities import Run, RunStatus, RunStep
from agentflow.runs.domain.errors import RunVersionConflictError
from agentflow.runs.infrastructure.models import RunModel, RunStepModel
from agentflow.runs.infrastructure.repositories import (
    SqlAlchemyAgentRunConfigurationRepository,
    SqlAlchemyRunRepository,
    SqlAlchemyRunStepRepository,
)

pytestmark = pytest.mark.integration


def make_active_agent() -> Agent:
    agent = Agent.create(
        name="Runner",
        description="",
        system_prompt="Run",
        model="gpt-4o-mini",
        temperature=0.5,
        max_steps=7,
        timeout_seconds=60,
    )
    agent.activate()
    return agent


@pytest.fixture
async def run_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(RunStepModel.__table__.drop, checkfirst=True)
        await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.create)
        await connection.run_sync(RunModel.__table__.create)
        await connection.run_sync(RunStepModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(RunStepModel.__table__.drop, checkfirst=True)
            await connection.run_sync(RunModel.__table__.drop, checkfirst=True)
            await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await database.close()


async def test_run_and_step_repositories_with_optimistic_locking(
    run_database: Database,
) -> None:
    agent = make_active_agent()
    run = Run.create(agent_id=agent.id, input={"question": "Hi"}, max_steps=7)
    first_step = RunStep.create(
        run_id=run.id,
        sequence_number=1,
        node_name="llm",
        input={"prompt": "Hi"},
        idempotency_key="run-step-1",
    )

    async with run_database.session_factory() as session:
        await SqlAlchemyAgentRepository(session).add(agent)
        await SqlAlchemyRunRepository(session).add(run)
        await SqlAlchemyRunStepRepository(session).add(first_step)
        await session.commit()

    async with run_database.session_factory() as session:
        configuration = await SqlAlchemyAgentRunConfigurationRepository(session).get(
            agent.id
        )
        assert configuration is not None
        assert configuration.is_active
        assert configuration.max_steps == 7

        run_repository = SqlAlchemyRunRepository(session)
        stored = await run_repository.get(run.id)
        assert stored is not None
        assert stored.status is RunStatus.QUEUED

        steps = await SqlAlchemyRunStepRepository(session).list_for_run(run.id)
        assert [step.id for step in steps] == [first_step.id]

        stored.cancel()
        await run_repository.update(stored, expected_version=1)
        await session.commit()

    async with run_database.session_factory() as session:
        repository = SqlAlchemyRunRepository(session)
        stale = await repository.get(run.id)
        assert stale is not None
        with pytest.raises(RunVersionConflictError):
            await repository.update(stale, expected_version=1)
        await session.rollback()
