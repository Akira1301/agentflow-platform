import ast
import operator
from collections.abc import Sequence
from datetime import datetime
from typing import Any, ClassVar, Protocol

from pydantic import BaseModel, Field, field_validator, model_validator

from agentflow.tools.contracts import Tool
from agentflow.tools.exceptions import ToolExecutionError
from agentflow.tools.registry import ToolRegistry


class CalculatorInput(BaseModel):
    expression: str = Field(max_length=500)

    @field_validator("expression")
    @classmethod
    def validate_expression(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("expression must not be blank")
        return value


class CalculatorOutput(BaseModel):
    result: float


class CalculatorTool:
    name = "calculator"
    description = "Safely evaluates a numeric arithmetic expression"
    input_schema = CalculatorInput
    output_schema = CalculatorOutput
    timeout_seconds = 2.0
    idempotent = True
    sensitive_fields: frozenset[str] = frozenset()

    _binary_operators: ClassVar[dict[type[Any], Any]] = {
        ast.Add: operator.add,
        ast.Sub: operator.sub,
        ast.Mult: operator.mul,
        ast.Div: operator.truediv,
        ast.FloorDiv: operator.floordiv,
        ast.Mod: operator.mod,
        ast.Pow: operator.pow,
    }
    _unary_operators: ClassVar[dict[type[Any], Any]] = {
        ast.UAdd: operator.pos,
        ast.USub: operator.neg,
    }

    async def execute(self, parameters: CalculatorInput) -> CalculatorOutput:
        try:
            tree = ast.parse(parameters.expression, mode="eval")
            result = self._evaluate(tree.body)
        except (SyntaxError, ArithmeticError, ValueError, TypeError) as error:
            raise ToolExecutionError(
                f"Invalid arithmetic expression: {error}"
            ) from error
        if abs(result) > 1e100:
            raise ToolExecutionError("Calculator result is too large")
        return CalculatorOutput(result=float(result))

    def _evaluate(self, node: ast.AST) -> float | int:
        if isinstance(node, ast.Constant):
            if isinstance(node.value, bool) or not isinstance(node.value, (int, float)):
                raise ValueError("only numeric constants are allowed")
            return node.value
        if isinstance(node, ast.UnaryOp) and type(node.op) in self._unary_operators:
            return self._unary_operators[type(node.op)](self._evaluate(node.operand))
        if isinstance(node, ast.BinOp) and type(node.op) in self._binary_operators:
            left = self._evaluate(node.left)
            right = self._evaluate(node.right)
            if isinstance(node.op, ast.Pow) and abs(right) > 100:
                raise ValueError("exponent is too large")
            return self._binary_operators[type(node.op)](left, right)
        raise ValueError("unsupported operation")


class LogEntry(BaseModel):
    timestamp: datetime
    level: str
    message: str
    attributes: dict[str, Any] = Field(default_factory=dict)


class SearchLogsInput(BaseModel):
    query: str = ""
    level: str | None = None
    limit: int = Field(default=20, ge=1, le=100)


class SearchLogsOutput(BaseModel):
    entries: list[LogEntry]


class LogSearchBackend(Protocol):
    async def search(self, parameters: SearchLogsInput) -> Sequence[LogEntry]: ...


class InMemoryLogSearchBackend:
    def __init__(self, entries: Sequence[LogEntry] = ()) -> None:
        self._entries = tuple(entries)

    async def search(self, parameters: SearchLogsInput) -> Sequence[LogEntry]:
        query = parameters.query.casefold()
        level = parameters.level.casefold() if parameters.level else None
        matches = (
            entry
            for entry in self._entries
            if (not query or query in entry.message.casefold())
            and (level is None or entry.level.casefold() == level)
        )
        return tuple(matches)[: parameters.limit]


class SearchLogsTool:
    name = "search_logs"
    description = "Searches application log records"
    input_schema = SearchLogsInput
    output_schema = SearchLogsOutput
    timeout_seconds = 5.0
    idempotent = True
    sensitive_fields = frozenset({"authorization", "token"})

    def __init__(self, backend: LogSearchBackend) -> None:
        self._backend = backend

    async def execute(self, parameters: SearchLogsInput) -> SearchLogsOutput:
        return SearchLogsOutput(entries=await self._backend.search(parameters))


class MetricPoint(BaseModel):
    timestamp: datetime
    value: float
    labels: dict[str, str] = Field(default_factory=dict)


class QueryMetricsInput(BaseModel):
    metric: str = Field(min_length=1, max_length=255)
    start_at: datetime | None = None
    end_at: datetime | None = None
    labels: dict[str, str] = Field(default_factory=dict)
    limit: int = Field(default=100, ge=1, le=1000)

    @model_validator(mode="after")
    def validate_period(self) -> "QueryMetricsInput":
        if self.start_at and self.end_at and self.start_at > self.end_at:
            raise ValueError("start_at must not be after end_at")
        return self


class QueryMetricsOutput(BaseModel):
    metric: str
    points: list[MetricPoint]


class MetricsBackend(Protocol):
    async def query(self, parameters: QueryMetricsInput) -> Sequence[MetricPoint]: ...


class InMemoryMetricsBackend:
    def __init__(self, metrics: dict[str, Sequence[MetricPoint]] | None = None) -> None:
        self._metrics = metrics or {}

    async def query(self, parameters: QueryMetricsInput) -> Sequence[MetricPoint]:
        matches = (
            point
            for point in self._metrics.get(parameters.metric, ())
            if (parameters.start_at is None or point.timestamp >= parameters.start_at)
            and (parameters.end_at is None or point.timestamp <= parameters.end_at)
            and all(
                point.labels.get(key) == value
                for key, value in parameters.labels.items()
            )
        )
        return tuple(matches)[: parameters.limit]


class QueryMetricsTool:
    name = "query_metrics"
    description = "Queries time-series application metrics"
    input_schema = QueryMetricsInput
    output_schema = QueryMetricsOutput
    timeout_seconds = 5.0
    idempotent = True
    sensitive_fields: frozenset[str] = frozenset()

    def __init__(self, backend: MetricsBackend) -> None:
        self._backend = backend

    async def execute(self, parameters: QueryMetricsInput) -> QueryMetricsOutput:
        points = await self._backend.query(parameters)
        return QueryMetricsOutput(metric=parameters.metric, points=points)


def register_builtin_tools(
    registry: ToolRegistry,
    *,
    log_backend: LogSearchBackend | None = None,
    metrics_backend: MetricsBackend | None = None,
    readonly_sql_tool: Tool[Any, Any] | None = None,
) -> None:
    registry.register(CalculatorTool())
    registry.register(SearchLogsTool(log_backend or InMemoryLogSearchBackend()))
    registry.register(QueryMetricsTool(metrics_backend or InMemoryMetricsBackend()))
    if readonly_sql_tool is not None:
        registry.register(readonly_sql_tool)
