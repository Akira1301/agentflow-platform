import os
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import select

from agentflow.infrastructure.database.connection import Database
from agentflow.tools.builtins import register_builtin_tools
from agentflow.tools.domain import ToolCallStatus
from agentflow.tools.models import ToolCallModel
from agentflow.tools.registry import ToolRegistry
from agentflow.tools.sqlalchemy import SqlAlchemyToolCallRecorder

pytestmark = pytest.mark.integration


@pytest.fixture
async def tool_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(ToolCallModel.__table__.drop, checkfirst=True)
        await connection.run_sync(ToolCallModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(ToolCallModel.__table__.drop, checkfirst=True)
        await database.close()


async def test_registry_persists_completed_tool_call(tool_database: Database) -> None:
    registry = ToolRegistry(
        recorder=SqlAlchemyToolCallRecorder(tool_database.session_factory),
        max_retries=0,
    )
    register_builtin_tools(registry)

    output = await registry.execute("calculator", {"expression": "6 * 7"})

    assert output.model_dump() == {"result": 42.0}
    async with tool_database.session_factory() as session:
        call = (await session.scalars(select(ToolCallModel))).one()
        assert call.tool_name == "calculator"
        assert call.status is ToolCallStatus.COMPLETED
        assert call.input == {"expression": "6 * 7"}
        assert call.output == {"result": 42.0}
        assert call.attempt_count == 1
