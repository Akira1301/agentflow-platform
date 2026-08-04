import hashlib
import json
import logging
from dataclasses import dataclass
from time import perf_counter
from typing import Any, Protocol

import sqlglot
from pydantic import BaseModel, Field, field_validator
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine
from sqlglot import exp
from sqlglot.errors import ParseError

from agentflow.core.config import Settings
from agentflow.tools.exceptions import (
    ReadonlySQLConnectionNotFoundError,
    ReadonlySQLPolicyError,
    ReadonlySQLResultTooLargeError,
    ToolExecutionError,
    ToolTimeoutError,
    ToolTransientError,
)
from agentflow.tools.masking import DEFAULT_SENSITIVE_FIELDS, MASK, mask_sensitive_data

logger = logging.getLogger(__name__)

_FORBIDDEN_AST_NODES = frozenset(
    {
        "alter",
        "command",
        "commit",
        "copy",
        "create",
        "delete",
        "drop",
        "insert",
        "into",
        "lock",
        "merge",
        "rollback",
        "transaction",
        "truncate_table",
        "update",
    }
)


class ExecuteReadonlySQLInput(BaseModel):
    connection_alias: str = Field(
        min_length=1, max_length=64, pattern=r"^[a-z][a-z0-9_-]*$"
    )
    query: str = Field(min_length=1, max_length=20000)
    max_rows: int = Field(default=100, ge=1, le=10000)

    @field_validator("query")
    @classmethod
    def query_must_not_be_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("query must not be blank")
        return value


class ExecuteReadonlySQLOutput(BaseModel):
    columns: list[str]
    rows: list[dict[str, Any]]
    row_count: int
    truncated: bool


@dataclass(frozen=True, slots=True)
class ParsedReadonlyQuery:
    sql: str
    tables: frozenset[str]
    sensitive_output_columns: frozenset[str]
    mask_all_columns: bool


@dataclass(frozen=True, slots=True)
class ReadonlySQLConnectionPolicy:
    allowed_schemas: frozenset[str]
    allowed_tables: frozenset[str]
    sensitive_columns: frozenset[str]
    allowed_functions: frozenset[str] = frozenset()


@dataclass(frozen=True, slots=True)
class ReadonlySQLAuditEntry:
    connection_alias: str
    query_fingerprint: str
    tables: tuple[str, ...]
    max_rows: int
    status: str
    returned_rows: int
    duration_ms: int
    error_type: str | None = None


class ReadonlySQLAuditor(Protocol):
    async def record(self, entry: ReadonlySQLAuditEntry) -> None: ...


class LoggingReadonlySQLAuditor:
    async def record(self, entry: ReadonlySQLAuditEntry) -> None:
        logger.info(
            "Read-only SQL audit",
            extra={
                "tool_data": {
                    "connection_alias": entry.connection_alias,
                    "query_fingerprint": entry.query_fingerprint,
                    "tables": entry.tables,
                    "max_rows": entry.max_rows,
                    "status": entry.status,
                    "returned_rows": entry.returned_rows,
                    "duration_ms": entry.duration_ms,
                    "error_type": entry.error_type,
                }
            },
        )


class ReadonlySQLExecutor:
    def __init__(self, engines: dict[str, AsyncEngine]) -> None:
        self._engines = engines

    async def execute(
        self,
        *,
        connection_alias: str,
        sql: str,
        max_rows: int,
        statement_timeout_ms: int,
        max_result_bytes: int,
    ) -> tuple[list[str], list[dict[str, Any]], bool]:
        engine = self._engines.get(connection_alias)
        if engine is None:
            raise ReadonlySQLConnectionNotFoundError(
                f"Unknown read-only SQL connection alias: {connection_alias}"
            )
        wrapped_sql = (
            f"SELECT * FROM ({sql}) AS agentflow_readonly_result LIMIT {max_rows + 1}"
        )
        try:
            async with engine.connect() as connection:
                async with connection.begin():
                    await connection.execute(text("SET TRANSACTION READ ONLY"))
                    await connection.execute(
                        text("SELECT set_config('statement_timeout', :timeout, true)"),
                        {"timeout": f"{statement_timeout_ms}ms"},
                    )
                    async with connection.stream(
                        text(wrapped_sql),
                        execution_options={"yield_per": 1, "max_row_buffer": 1},
                    ) as result:
                        columns = [str(column) for column in result.keys()]
                        rows: list[dict[str, Any]] = []
                        result_size = len(json.dumps(columns).encode())
                        truncated = False
                        async for row in result:
                            if len(rows) >= max_rows:
                                truncated = True
                                break
                            mapped = dict(zip(columns, row, strict=True))
                            result_size += len(
                                json.dumps(
                                    mapped,
                                    default=str,
                                    ensure_ascii=False,
                                    separators=(",", ":"),
                                ).encode()
                            )
                            if result_size > max_result_bytes:
                                raise ReadonlySQLResultTooLargeError(
                                    "Read-only SQL result exceeds the configured "
                                    "size limit"
                                )
                            rows.append(mapped)
        except DBAPIError as error:
            if _find_sqlstate(error) == "57014":
                raise ToolTimeoutError("Read-only SQL statement timed out") from error
            _raise_database_execution_error(error)
        except ReadonlySQLResultTooLargeError:
            raise
        except SQLAlchemyError as error:
            _raise_database_execution_error(error)
        except Exception as error:
            if _find_sqlstate(error) == "57014":
                raise ToolTimeoutError("Read-only SQL statement timed out") from error
            _raise_database_execution_error(error)

        return columns, rows, truncated

    async def close(self) -> None:
        for engine in self._engines.values():
            await engine.dispose()


class ExecuteReadonlySQLTool:
    name = "execute_readonly_sql"
    description = "Executes one allowlisted, read-only PostgreSQL SELECT query"
    input_schema = ExecuteReadonlySQLInput
    output_schema = ExecuteReadonlySQLOutput
    idempotent = True
    sensitive_fields = frozenset({"query"})

    def __init__(
        self,
        *,
        executor: ReadonlySQLExecutor,
        policies: dict[str, ReadonlySQLConnectionPolicy],
        statement_timeout_seconds: float,
        max_rows: int,
        max_result_bytes: int,
        auditor: ReadonlySQLAuditor | None = None,
    ) -> None:
        self._executor = executor
        self._policies = policies
        self._statement_timeout_ms = max(1, round(statement_timeout_seconds * 1000))
        self._max_rows = max_rows
        self._max_result_bytes = max_result_bytes
        self._auditor = auditor or LoggingReadonlySQLAuditor()
        self.timeout_seconds = statement_timeout_seconds + 1

    async def execute(
        self, parameters: ExecuteReadonlySQLInput
    ) -> ExecuteReadonlySQLOutput:
        started_at = perf_counter()
        fingerprint = hashlib.sha256(parameters.query.encode()).hexdigest()
        parsed: ParsedReadonlyQuery | None = None
        returned_rows = 0
        try:
            policy = self._policies.get(parameters.connection_alias)
            if policy is None:
                raise ReadonlySQLConnectionNotFoundError(
                    "Unknown read-only SQL connection alias"
                )
            parsed = parse_and_validate_readonly_sql(parameters.query, policy)
            effective_max_rows = min(parameters.max_rows, self._max_rows)
            columns, rows, truncated = await self._executor.execute(
                connection_alias=parameters.connection_alias,
                sql=parsed.sql,
                max_rows=effective_max_rows,
                statement_timeout_ms=self._statement_timeout_ms,
                max_result_bytes=self._max_result_bytes,
            )
            rows = _mask_rows(
                rows,
                columns=columns,
                sensitive_columns=(
                    policy.sensitive_columns | parsed.sensitive_output_columns
                ),
                mask_all=parsed.mask_all_columns,
            )
            output = ExecuteReadonlySQLOutput(
                columns=columns,
                rows=rows,
                row_count=len(rows),
                truncated=truncated,
            )
            returned_rows = output.row_count
            if len(output.model_dump_json().encode()) > self._max_result_bytes:
                raise ReadonlySQLResultTooLargeError(
                    "Read-only SQL result exceeds the configured size limit"
                )
        except Exception as error:
            await self._audit(
                parameters,
                fingerprint=fingerprint,
                parsed=parsed,
                status="failed",
                returned_rows=returned_rows,
                started_at=started_at,
                error_type=type(error).__name__,
            )
            raise
        await self._audit(
            parameters,
            fingerprint=fingerprint,
            parsed=parsed,
            status="completed",
            returned_rows=returned_rows,
            started_at=started_at,
        )
        return output

    async def _audit(
        self,
        parameters: ExecuteReadonlySQLInput,
        *,
        fingerprint: str,
        parsed: ParsedReadonlyQuery | None,
        status: str,
        returned_rows: int,
        started_at: float,
        error_type: str | None = None,
    ) -> None:
        await self._auditor.record(
            ReadonlySQLAuditEntry(
                connection_alias=parameters.connection_alias,
                query_fingerprint=fingerprint,
                tables=tuple(sorted(parsed.tables)) if parsed else (),
                max_rows=min(parameters.max_rows, self._max_rows),
                status=status,
                returned_rows=returned_rows,
                duration_ms=round((perf_counter() - started_at) * 1000),
                error_type=error_type,
            )
        )

    async def close(self) -> None:
        await self._executor.close()


def parse_and_validate_readonly_sql(
    query: str, policy: ReadonlySQLConnectionPolicy
) -> ParsedReadonlyQuery:
    try:
        statements = [
            statement
            for statement in sqlglot.parse(query, read="postgres")
            if statement is not None
        ]
    except ParseError as error:
        raise ReadonlySQLPolicyError("SQL query could not be parsed") from error
    if len(statements) != 1:
        raise ReadonlySQLPolicyError("Exactly one SQL statement is required")
    expression = statements[0]
    if not isinstance(expression, exp.Query) or expression.find(exp.Select) is None:
        raise ReadonlySQLPolicyError("Only SELECT queries are allowed")
    forbidden = next(
        (node.key for node in expression.walk() if node.key in _FORBIDDEN_AST_NODES),
        None,
    )
    if forbidden is not None:
        raise ReadonlySQLPolicyError(
            f"SQL construct '{forbidden}' is not allowed in read-only queries"
        )

    allowed_functions = {name.casefold() for name in policy.allowed_functions}
    for function in expression.find_all(exp.Func):
        function_name = _function_name(function)
        if function_name not in allowed_functions:
            raise ReadonlySQLPolicyError(
                f"SQL function '{function_name}' is not allowed for this connection"
            )

    cte_names = {cte.alias_or_name.casefold() for cte in expression.find_all(exp.CTE)}
    allowed_schemas = {schema.casefold() for schema in policy.allowed_schemas}
    allowed_tables = {table.casefold() for table in policy.allowed_tables}
    tables: set[str] = set()
    for table in expression.find_all(exp.Table):
        table_name = table.name.casefold()
        schema_name = table.db.casefold() if table.db else ""
        if not schema_name and table_name in cte_names:
            continue
        if table.catalog:
            raise ReadonlySQLPolicyError("Cross-database table access is not allowed")
        if not schema_name:
            raise ReadonlySQLPolicyError("All tables must be schema-qualified")
        qualified_name = f"{schema_name}.{table_name}"
        if schema_name not in allowed_schemas or qualified_name not in allowed_tables:
            raise ReadonlySQLPolicyError(
                f"Table '{qualified_name}' is not allowed for this connection"
            )
        tables.add(qualified_name)

    sensitive_columns = {column.casefold() for column in policy.sensitive_columns}
    sensitive_references = {
        id(column): column
        for column in expression.find_all(exp.Column)
        if column.name.casefold() in sensitive_columns
    }
    sensitive_output_columns: set[str] = set()
    covered_references: set[int] = set()
    root_select = expression.find(exp.Select)
    if root_select is not None:
        for projection in root_select.expressions:
            projection_sensitive = {
                id(column)
                for column in projection.find_all(exp.Column)
                if id(column) in sensitive_references
            }
            if projection_sensitive:
                covered_references.update(projection_sensitive)
                sensitive_output_columns.add(projection.alias_or_name.casefold())
    return ParsedReadonlyQuery(
        sql=expression.sql(dialect="postgres"),
        tables=frozenset(tables),
        sensitive_output_columns=frozenset(sensitive_output_columns),
        mask_all_columns=set(sensitive_references) != covered_references,
    )


def build_execute_readonly_sql_tool(settings: Settings) -> ExecuteReadonlySQLTool:
    engines: dict[str, AsyncEngine] = {}
    policies: dict[str, ReadonlySQLConnectionPolicy] = {}
    for alias, connection in settings.readonly_sql_connections.items():
        engines[alias] = create_async_engine(
            connection.database_url.get_secret_value(), pool_pre_ping=True
        )
        policies[alias] = ReadonlySQLConnectionPolicy(
            allowed_schemas=connection.allowed_schemas,
            allowed_tables=connection.allowed_tables,
            sensitive_columns=connection.sensitive_columns,
            allowed_functions=connection.allowed_functions,
        )
    return ExecuteReadonlySQLTool(
        executor=ReadonlySQLExecutor(engines),
        policies=policies,
        statement_timeout_seconds=settings.readonly_sql_statement_timeout_seconds,
        max_rows=settings.readonly_sql_max_rows,
        max_result_bytes=settings.readonly_sql_max_result_bytes,
    )


def _function_name(function: exp.Func) -> str:
    if isinstance(function, exp.Anonymous):
        return function.name.casefold()
    return function.sql_name().casefold()


def _raise_database_execution_error(error: Exception) -> None:
    sqlstate = _find_sqlstate(error)
    if sqlstate is not None and sqlstate[:2] in {"08", "40", "53", "57"}:
        raise ToolTransientError(
            "Read-only SQL database is temporarily unavailable"
        ) from error
    raise ToolExecutionError("Read-only SQL execution failed") from error


def _find_sqlstate(error: BaseException) -> str | None:
    current: BaseException | None = error
    seen: set[int] = set()
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        sqlstate = getattr(current, "sqlstate", None)
        if isinstance(sqlstate, str):
            return sqlstate
        original = getattr(current, "orig", None)
        current = original if isinstance(original, BaseException) else current.__cause__
    return None


def _mask_rows(
    rows: list[dict[str, Any]],
    *,
    columns: list[str],
    sensitive_columns: frozenset[str],
    mask_all: bool,
) -> list[dict[str, Any]]:
    all_sensitive_columns = sensitive_columns | DEFAULT_SENSITIVE_FIELDS
    normalized = {column.casefold() for column in all_sensitive_columns}
    masked_rows: list[dict[str, Any]] = []
    for row in rows:
        masked = mask_sensitive_data(row, all_sensitive_columns)
        if mask_all:
            masked = {column: MASK for column in columns}
        else:
            masked = {
                column: MASK if column.casefold() in normalized else value
                for column, value in masked.items()
            }
        masked_rows.append(masked)
    return masked_rows
