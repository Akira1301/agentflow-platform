from typing import Annotated
from uuid import UUID

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.api.dependencies import get_session
from agentflow.runs.application.service import RunService
from agentflow.runs.infrastructure.unit_of_work import SqlAlchemyRunUnitOfWork


def get_run_service(
    request: Request,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> RunService:
    return RunService(
        SqlAlchemyRunUnitOfWork(session),
        correlation_id=UUID(request.state.correlation_id),
        coordination=request.app.state.coordination,
        cancellation_ttl_seconds=request.app.state.settings.redis_cancellation_ttl_seconds,
    )
