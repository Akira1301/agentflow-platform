from typing import Any

import pytest

from agentflow.tools.exceptions import (
    ReadonlySQLPolicyError,
    ReadonlySQLResultTooLargeError,
    ToolTimeoutError,
)
from agentflow.tools.readonly_sql import (
    ExecuteReadonlySQLInput,
    ExecuteReadonlySQLTool,
    ReadonlySQLAuditEntry,
    ReadonlySQLConnectionPolicy,
    parse_and_validate_readonly_sql,
)

POLICY = ReadonlySQLConnectionPolicy(
    allowed_schemas=frozenset({"public"}),
    allowed_tables=frozenset({"public.agents", "public.runs"}),
    sensitive_columns=frozenset({"password", "system_prompt"}),
    allowed_functions=frozenset({"pg_sleep"}),
)


class ExecutorStub:
    def __init__(
        self,
        *,
        columns: list[str] | None = None,
        rows: list[dict[str, Any]] | None = None,
        truncated: bool = False,
        error: Exception | None = None,
    ) -> None:
        self.columns = columns or ["id"]
        self.rows = rows or [{"id": 1}]
        self.truncated = truncated
        self.error = error
        self.calls: list[dict[str, Any]] = []

    async def execute(self, **kwargs):
        self.calls.append(kwargs)
        if self.error is not None:
            raise self.error
        return self.columns, self.rows, self.truncated

    async def close(self) -> None:
        return None


class AuditStub:
    def __init__(self) -> None:
        self.entries: list[ReadonlySQLAuditEntry] = []

    async def record(self, entry: ReadonlySQLAuditEntry) -> None:
        self.entries.append(entry)


def parse(query: str):
    return parse_and_validate_readonly_sql(query, POLICY)


def test_comments_do_not_bypass_ast_validation() -> None:
    parsed = parse(
        "SELECT id FROM public.agents /* ; DROP TABLE public.agents */ -- DELETE"
    )

    assert parsed.tables == frozenset({"public.agents"})
    with pytest.raises(ReadonlySQLPolicyError):
        parse("SELECT id FROM public.agents; /* harmless */ DELETE FROM public.agents")


def test_rejects_multiple_statements() -> None:
    with pytest.raises(ReadonlySQLPolicyError, match="Exactly one"):
        parse("SELECT 1; SELECT 2")


def test_rejects_data_modifying_cte() -> None:
    with pytest.raises(ReadonlySQLPolicyError):
        parse(
            "WITH changed AS (DELETE FROM public.agents RETURNING id) "
            "SELECT id FROM changed"
        )


@pytest.mark.parametrize(
    "query",
    [
        "InSeRt INTO public.agents (name) VALUES ('x') RETURNING name",
        "uPdAtE public.agents SET name = 'x' RETURNING name",
        "DeLeTe FROM public.agents RETURNING id",
        "CrEaTe TABLE public.bad (id int)",
        "SeLeCt id InTo public.bad FROM public.agents",
        "SeLeCt id FROM public.agents FoR UpDaTe",
    ],
)
def test_rejects_mixed_case_mutating_constructs(query: str) -> None:
    with pytest.raises(ReadonlySQLPolicyError):
        parse(query)


def test_allows_nested_selects_and_ctes() -> None:
    parsed = parse(
        "WITH source AS (SELECT id FROM public.agents) "
        "SELECT id FROM (SELECT id FROM source) nested"
    )

    assert parsed.tables == frozenset({"public.agents"})


@pytest.mark.parametrize(
    "query",
    [
        "SELECT * FROM private.agents",
        "SELECT * FROM public.secrets",
        "SELECT * FROM agents",
        "SELECT * FROM other.public.agents",
    ],
)
def test_rejects_forbidden_or_ambiguous_tables(query: str) -> None:
    with pytest.raises(ReadonlySQLPolicyError):
        parse(query)


@pytest.mark.parametrize(
    "query",
    [
        "SELECT pg_read_file('/etc/passwd')",
        "SELECT dblink('unsafe', 'SELECT 1')",
        "SELECT pg_catalog.set_config('search_path', 'private', false)",
    ],
)
def test_rejects_non_allowlisted_postgresql_functions(query: str) -> None:
    with pytest.raises(ReadonlySQLPolicyError, match="function"):
        parse(query)


async def test_enforces_row_limit_masks_sensitive_columns_and_audits() -> None:
    executor = ExecutorStub(
        columns=["id", "password"],
        rows=[{"id": 1, "password": "secret"}],
        truncated=True,
    )
    auditor = AuditStub()
    tool = ExecuteReadonlySQLTool(
        executor=executor,  # type: ignore[arg-type]
        policies={"main": POLICY},
        statement_timeout_seconds=1,
        max_rows=10,
        max_result_bytes=10000,
        auditor=auditor,
    )

    output = await tool.execute(
        ExecuteReadonlySQLInput(
            connection_alias="main",
            query="SELECT id, password FROM public.agents",
            max_rows=100,
        )
    )

    assert executor.calls[0]["max_rows"] == 10
    assert output.rows == [{"id": 1, "password": "***"}]
    assert output.truncated
    assert auditor.entries[0].status == "completed"
    assert auditor.entries[0].query_fingerprint
    assert "SELECT" not in repr(auditor.entries[0])


async def test_rejects_too_large_result_and_audits_failure() -> None:
    auditor = AuditStub()
    tool = ExecuteReadonlySQLTool(
        executor=ExecutorStub(columns=["value"], rows=[{"value": "x" * 2000}]),  # type: ignore[arg-type]
        policies={"main": POLICY},
        statement_timeout_seconds=1,
        max_rows=10,
        max_result_bytes=1024,
        auditor=auditor,
    )

    with pytest.raises(ReadonlySQLResultTooLargeError):
        await tool.execute(
            ExecuteReadonlySQLInput(
                connection_alias="main", query="SELECT 1 AS value", max_rows=1
            )
        )

    assert auditor.entries[0].status == "failed"
    assert auditor.entries[0].error_type == "ReadonlySQLResultTooLargeError"


async def test_timeout_is_propagated_and_audited() -> None:
    auditor = AuditStub()
    tool = ExecuteReadonlySQLTool(
        executor=ExecutorStub(error=ToolTimeoutError("timeout")),  # type: ignore[arg-type]
        policies={"main": POLICY},
        statement_timeout_seconds=0.01,
        max_rows=10,
        max_result_bytes=10000,
        auditor=auditor,
    )

    with pytest.raises(ToolTimeoutError):
        await tool.execute(
            ExecuteReadonlySQLInput(
                connection_alias="main", query="SELECT pg_sleep(1)", max_rows=1
            )
        )

    assert auditor.entries[0].error_type == "ToolTimeoutError"
