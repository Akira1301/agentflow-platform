from uuid import UUID

from agentflow.infrastructure.database.connection import SessionFactory
from agentflow.knowledge.domain.entities import KnowledgeBase
from agentflow.knowledge.infrastructure.repositories import (
    SqlAlchemyKnowledgeBaseRepository,
)


class SqlAlchemyKnowledgeBaseLoader:
    def __init__(self, session_factory: SessionFactory) -> None:
        self._session_factory = session_factory

    async def get(self, knowledge_base_id: UUID) -> KnowledgeBase | None:
        async with self._session_factory() as session:
            return await SqlAlchemyKnowledgeBaseRepository(session).get(
                knowledge_base_id
            )
