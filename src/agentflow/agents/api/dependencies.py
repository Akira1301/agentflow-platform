from typing import Annotated

from fastapi import Depends
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.agents.application.service import AgentService
from agentflow.agents.infrastructure.unit_of_work import SqlAlchemyAgentUnitOfWork
from agentflow.api.dependencies import get_session


def get_agent_service(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> AgentService:
    return AgentService(SqlAlchemyAgentUnitOfWork(session))
