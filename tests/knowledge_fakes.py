from collections.abc import Sequence
from copy import deepcopy
from uuid import UUID

from agentflow.knowledge.domain.entities import (
    Document,
    DocumentChunk,
    KnowledgeBase,
)


class InMemoryKnowledgeBaseRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, KnowledgeBase] = {}

    async def add(self, item: KnowledgeBase) -> None:
        self.items[item.id] = deepcopy(item)

    async def get(self, item_id: UUID) -> KnowledgeBase | None:
        item = self.items.get(item_id)
        return None if item is None else deepcopy(item)

    async def list(
        self, *, offset: int, limit: int
    ) -> tuple[Sequence[KnowledgeBase], int]:
        items = sorted(self.items.values(), key=lambda item: (item.created_at, item.id))
        return tuple(deepcopy(items[offset : offset + limit])), len(items)

    async def update(self, item: KnowledgeBase) -> None:
        self.items[item.id] = deepcopy(item)

    async def delete(self, item_id: UUID) -> bool:
        return self.items.pop(item_id, None) is not None


class InMemoryDocumentRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, Document] = {}

    async def add(self, item: Document) -> None:
        self.items[item.id] = deepcopy(item)

    async def get(self, item_id: UUID) -> Document | None:
        item = self.items.get(item_id)
        return None if item is None else deepcopy(item)

    async def get_by_checksum(
        self, *, knowledge_base_id: UUID, checksum: str
    ) -> Document | None:
        item = next(
            (
                item
                for item in self.items.values()
                if item.knowledge_base_id == knowledge_base_id
                and item.checksum == checksum
            ),
            None,
        )
        return None if item is None else deepcopy(item)

    async def list_for_knowledge_base(
        self, *, knowledge_base_id: UUID, offset: int, limit: int
    ) -> tuple[Sequence[Document], int]:
        items = [
            item
            for item in self.items.values()
            if item.knowledge_base_id == knowledge_base_id
        ]
        items.sort(key=lambda item: (item.created_at, item.id))
        return tuple(deepcopy(items[offset : offset + limit])), len(items)

    async def update(self, item: Document) -> None:
        self.items[item.id] = deepcopy(item)

    async def delete(self, item_id: UUID) -> bool:
        return self.items.pop(item_id, None) is not None


class InMemoryDocumentChunkRepository:
    def __init__(self) -> None:
        self.items: dict[UUID, DocumentChunk] = {}

    async def add_many(self, chunks: Sequence[DocumentChunk]) -> None:
        self.items.update({chunk.id: deepcopy(chunk) for chunk in chunks})

    async def list_for_document(self, document_id: UUID) -> Sequence[DocumentChunk]:
        chunks = [
            chunk for chunk in self.items.values() if chunk.document_id == document_id
        ]
        chunks.sort(key=lambda chunk: chunk.sequence_number)
        return tuple(deepcopy(chunks))

    async def update_vector_ids(self, chunks: Sequence[DocumentChunk]) -> None:
        for chunk in chunks:
            self.items[chunk.id] = deepcopy(chunk)


class InMemoryKnowledgeUnitOfWork:
    def __init__(self) -> None:
        self.knowledge_bases = InMemoryKnowledgeBaseRepository()
        self.documents = InMemoryDocumentRepository()
        self.chunks = InMemoryDocumentChunkRepository()

    async def __aenter__(self) -> "InMemoryKnowledgeUnitOfWork":
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_value: BaseException | None,
        traceback: object | None,
    ) -> None:
        return None

    async def commit(self) -> None:
        return None
