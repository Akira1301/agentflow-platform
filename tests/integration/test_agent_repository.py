import os
from collections.abc import AsyncIterator

import pytest

from agentflow.agents.domain.entity import Agent, AgentStatus
from agentflow.agents.domain.errors import AgentVersionConflictError
from agentflow.agents.infrastructure.models import AgentModel
from agentflow.agents.infrastructure.repository import SqlAlchemyAgentRepository
from agentflow.infrastructure.database.connection import Database

pytestmark = pytest.mark.integration


def make_agent(name: str) -> Agent:
    return Agent.create(
        name=name,
        description="description",
        system_prompt="prompt",
        model="gpt-4o-mini",
        temperature=0.5,
        max_steps=10,
        timeout_seconds=60,
    )


@pytest.fixture
async def agent_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(AgentModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(AgentModel.__table__.drop, checkfirst=True)
        await database.close()


async def test_repository_crud_filter_and_optimistic_locking(
    agent_database: Database,
) -> None:
    first = make_agent("First")
    second = make_agent("Second")

    async with agent_database.session_factory() as session:
        repository = SqlAlchemyAgentRepository(session)
        await repository.add(first)
        await repository.add(second)
        await session.commit()

    async with agent_database.session_factory() as session:
        repository = SqlAlchemyAgentRepository(session)
        stored = await repository.get(first.id)
        assert stored is not None
        stored.activate()
        await repository.update(stored, expected_version=1)
        await session.commit()

    async with agent_database.session_factory() as session:
        repository = SqlAlchemyAgentRepository(session)
        active_agents, total = await repository.list(
            offset=0, limit=10, status=AgentStatus.ACTIVE
        )
        assert total == 1
        assert [agent.id for agent in active_agents] == [first.id]

        stale = make_agent("Stale")
        stale.id = first.id
        stale.version = 2
        with pytest.raises(AgentVersionConflictError):
            await repository.update(stale, expected_version=1)
        await session.rollback()

    async with agent_database.session_factory() as session:
        repository = SqlAlchemyAgentRepository(session)
        await repository.delete(second.id, expected_version=1)
        await session.commit()
        assert await repository.get(second.id) is None
