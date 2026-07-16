from typing import Annotated

from fastapi import Depends, Request
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.api.dependencies import get_session
from agentflow.core.config import Settings, get_settings
from agentflow.knowledge.application.service import KnowledgeService
from agentflow.knowledge.infrastructure.unit_of_work import (
    SqlAlchemyKnowledgeUnitOfWork,
)
from agentflow.knowledge.processing import TextDocumentProcessor


def get_knowledge_service(
    request: Request,
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> KnowledgeService:
    return KnowledgeService(
        SqlAlchemyKnowledgeUnitOfWork(session),
        TextDocumentProcessor(
            chunk_size=settings.knowledge_chunk_size,
            chunk_overlap=settings.knowledge_chunk_overlap,
            max_upload_bytes=settings.knowledge_max_upload_bytes,
        ),
        embedding_provider=request.app.state.embedding_provider,
        vector_store=request.app.state.vector_store,
    )
