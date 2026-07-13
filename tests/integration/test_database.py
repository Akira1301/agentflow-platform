import os
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text

from agentflow.infrastructure.database.connection import Database

pytestmark = pytest.mark.integration


@pytest.fixture
async def database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    try:
        yield database
    finally:
        await database.close()


async def test_database_connection_and_session_factory(database: Database) -> None:
    assert await database.is_available()

    async with database.session_factory() as session:
        result = await session.execute(text("SELECT 1"))

    assert result.scalar_one() == 1
