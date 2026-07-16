from types import TracebackType
from typing import Self

from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.knowledge.infrastructure.repositories import (
    SqlAlchemyDocumentChunkRepository,
    SqlAlchemyDocumentRepository,
    SqlAlchemyKnowledgeBaseRepository,
)


class SqlAlchemyKnowledgeUnitOfWork:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session
        self.knowledge_bases = SqlAlchemyKnowledgeBaseRepository(session)
        self.documents = SqlAlchemyDocumentRepository(session)
        self.chunks = SqlAlchemyDocumentChunkRepository(session)

    async def __aenter__(self) -> Self:
        await self._session.begin()
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        if self._session.in_transaction():
            await self._session.rollback()

    async def commit(self) -> None:
        await self._session.commit()
