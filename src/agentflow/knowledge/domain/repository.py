from collections.abc import Sequence
from typing import Protocol, Self
from uuid import UUID

from agentflow.knowledge.domain.entities import (
    Document,
    DocumentChunk,
    KnowledgeBase,
)


class KnowledgeBaseRepository(Protocol):
    async def add(self, knowledge_base: KnowledgeBase) -> None: ...

    async def get(self, knowledge_base_id: UUID) -> KnowledgeBase | None: ...

    async def list(
        self, *, offset: int, limit: int
    ) -> tuple[Sequence[KnowledgeBase], int]: ...

    async def update(self, knowledge_base: KnowledgeBase) -> None: ...

    async def delete(self, knowledge_base_id: UUID) -> bool: ...


class DocumentRepository(Protocol):
    async def add(self, document: Document) -> None: ...

    async def get(self, document_id: UUID) -> Document | None: ...

    async def get_by_checksum(
        self, *, knowledge_base_id: UUID, checksum: str
    ) -> Document | None: ...

    async def list_for_knowledge_base(
        self, *, knowledge_base_id: UUID, offset: int, limit: int
    ) -> tuple[Sequence[Document], int]: ...

    async def update(self, document: Document) -> None: ...

    async def delete(self, document_id: UUID) -> bool: ...


class DocumentChunkRepository(Protocol):
    async def add_many(self, chunks: Sequence[DocumentChunk]) -> None: ...

    async def list_for_document(self, document_id: UUID) -> Sequence[DocumentChunk]: ...

    async def update_vector_ids(self, chunks: Sequence[DocumentChunk]) -> None: ...


class KnowledgeUnitOfWork(Protocol):
    knowledge_bases: KnowledgeBaseRepository
    documents: DocumentRepository
    chunks: DocumentChunkRepository

    async def __aenter__(self) -> Self: ...

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None: ...

    async def commit(self) -> None: ...
