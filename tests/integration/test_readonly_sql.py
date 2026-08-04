import os
from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text

from agentflow.infrastructure.database.connection import Database
from agentflow.tools.exceptions import ReadonlySQLResultTooLargeError, ToolTimeoutError
from agentflow.tools.readonly_sql import (
    ExecuteReadonlySQLInput,
    ExecuteReadonlySQLTool,
    ReadonlySQLConnectionPolicy,
    ReadonlySQLExecutor,
)

pytestmark = pytest.mark.integration


@pytest.fixture
async def readonly_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")
    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.execute(text("DROP TABLE IF EXISTS public.readonly_sql_test"))
        await connection.execute(
            text(
                "CREATE TABLE public.readonly_sql_test "
                "(id integer PRIMARY KEY, label text, password text)"
            )
        )
        await connection.execute(
            text(
                "INSERT INTO public.readonly_sql_test (id, label, password) "
                "VALUES (1, 'first', 'one'), (2, 'second', 'two'), "
                "(3, 'third', 'three')"
            )
        )
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.execute(
                text("DROP TABLE IF EXISTS public.readonly_sql_test")
            )
        await database.close()


def make_tool(database: Database, *, timeout: float = 1) -> ExecuteReadonlySQLTool:
    return ExecuteReadonlySQLTool(
        executor=ReadonlySQLExecutor({"test": database.engine}),
        policies={
            "test": ReadonlySQLConnectionPolicy(
                allowed_schemas=frozenset({"public"}),
                allowed_tables=frozenset({"public.readonly_sql_test"}),
                sensitive_columns=frozenset({"password"}),
                allowed_functions=frozenset({"pg_sleep"}),
            )
        },
        statement_timeout_seconds=timeout,
        max_rows=2,
        max_result_bytes=10000,
    )


async def test_executes_nested_select_with_row_limit_and_masking(
    readonly_database: Database,
) -> None:
    tool = make_tool(readonly_database)

    result = await tool.execute(
        ExecuteReadonlySQLInput(
            connection_alias="test",
            query=(
                "SELECT id, label, password FROM "
                "(SELECT id, label, password FROM public.readonly_sql_test) rows "
                "ORDER BY id"
            ),
            max_rows=20,
        )
    )

    assert result.row_count == 2
    assert result.truncated
    assert result.rows == [
        {"id": "***", "label": "***", "password": "***"},
        {"id": "***", "label": "***", "password": "***"},
    ]


async def test_postgresql_statement_timeout_is_enforced(
    readonly_database: Database,
) -> None:
    tool = make_tool(readonly_database, timeout=0.02)

    with pytest.raises(ToolTimeoutError):
        await tool.execute(
            ExecuteReadonlySQLInput(
                connection_alias="test",
                query="SELECT pg_sleep(0.2)",
                max_rows=1,
            )
        )


async def test_streaming_stops_when_result_size_limit_is_exceeded(
    readonly_database: Database,
) -> None:
    tool = ExecuteReadonlySQLTool(
        executor=ReadonlySQLExecutor({"test": readonly_database.engine}),
        policies={
            "test": ReadonlySQLConnectionPolicy(
                allowed_schemas=frozenset({"public"}),
                allowed_tables=frozenset({"public.readonly_sql_test"}),
                sensitive_columns=frozenset(),
                allowed_functions=frozenset({"repeat"}),
            )
        },
        statement_timeout_seconds=1,
        max_rows=100,
        max_result_bytes=1024,
    )

    with pytest.raises(ReadonlySQLResultTooLargeError):
        await tool.execute(
            ExecuteReadonlySQLInput(
                connection_alias="test",
                query=(
                    "SELECT repeat(label, 2000) AS payload "
                    "FROM public.readonly_sql_test"
                ),
                max_rows=100,
            )
        )
