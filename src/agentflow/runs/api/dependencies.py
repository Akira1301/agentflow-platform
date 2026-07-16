from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.api.dependencies import get_session
from agentflow.runs.application.service import RunService
from agentflow.runs.infrastructure.unit_of_work import SqlAlchemyRunUnitOfWork


def get_run_service(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> RunService:
    return RunService(SqlAlchemyRunUnitOfWork(session))
