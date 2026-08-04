from contextvars import ContextVar, Token
from dataclasses import dataclass
from uuid import UUID


@dataclass(frozen=True, slots=True)
class AnalyticsContext:
    run_id: UUID
    agent_id: UUID


analytics_context: ContextVar[AnalyticsContext | None] = ContextVar(
    "analytics_context", default=None
)


def set_analytics_context(context: AnalyticsContext) -> Token[AnalyticsContext | None]:
    return analytics_context.set(context)
