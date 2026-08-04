from typing import Any

import pytest

from agentflow.knowledge.application.service import KnowledgeService
from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.knowledge.embeddings.mock import MockEmbeddingProvider
from agentflow.knowledge.processing import TextDocumentProcessor
from agentflow.knowledge.vector_store import (
    VectorRecord,
    VectorSearchResult,
)
from tests.knowledge_fakes import InMemoryKnowledgeUnitOfWork


class FakeVectorStore:
    def __init__(self) -> None:
        self.collections: dict[str, int] = {}
        self.records: dict[str, dict[str, VectorRecord]] = {}
        self.deleted_documents: list[tuple[str, str]] = []

    async def ensure_collection(self, name: str, *, dimension: int) -> None:
        self.collections[name] = dimension

    async def delete_collection(self, name: str) -> None:
        self.collections.pop(name, None)
        self.records.pop(name, None)

    async def upsert(self, name: str, records: tuple[VectorRecord, ...]) -> None:
        collection = self.records.setdefault(name, {})
        collection.update({record.id: record for record in records})

    async def delete_document(self, name: str, document_id: str) -> None:
        self.deleted_documents.append((name, document_id))
        collection = self.records.get(name, {})
        self.records[name] = {
            key: value
            for key, value in collection.items()
            if value.payload["document_id"] != document_id
        }

    async def search(
        self,
        name: str,
        vector: tuple[float, ...],
        *,
        metadata_filters: dict[str, Any],
        top_k: int,
        score_threshold: float | None,
    ) -> tuple[VectorSearchResult, ...]:
        return ()

    async def close(self) -> None:
        return None


async def test_indexing_and_reindexing_are_idempotent() -> None:
    unit_of_work = InMemoryKnowledgeUnitOfWork()
    vector_store = FakeVectorStore()
    service = KnowledgeService(
        unit_of_work,
        TextDocumentProcessor(chunk_size=10, chunk_overlap=2, max_upload_bytes=10_000),
        embedding_provider=MockEmbeddingProvider(dimension=16),
        vector_store=vector_store,
    )
    knowledge_base = await service.create_knowledge_base(
        name="Docs", description="", embedding_model="mock-embedding"
    )
    uploaded = await service.upload_document(
        knowledge_base.id,
        filename="notes.txt",
        content_type="text/plain",
        content=b"alpha beta gamma delta",
        metadata={"tenant": "demo"},
    )
    collection = next(iter(vector_store.records))
    first_ids = set(vector_store.records[collection])

    reindexed = await service.reindex_document(knowledge_base.id, uploaded.document.id)

    assert set(vector_store.records[collection]) == first_ids
    assert len(vector_store.records[collection]) == len(reindexed.chunks)
    assert all(chunk.vector_id == str(chunk.id) for chunk in reindexed.chunks)
    record = next(iter(vector_store.records[collection].values()))
    assert record.payload["document_id"] == str(uploaded.document.id)
    assert record.payload["chunk_id"] in first_ids


async def test_deleting_document_removes_vectors() -> None:
    unit_of_work = InMemoryKnowledgeUnitOfWork()
    vector_store = FakeVectorStore()
    service = KnowledgeService(
        unit_of_work,
        TextDocumentProcessor(chunk_size=20, chunk_overlap=2, max_upload_bytes=10_000),
        embedding_provider=MockEmbeddingProvider(dimension=8),
        vector_store=vector_store,
    )
    knowledge_base = await service.create_knowledge_base(
        name="Docs", description="", embedding_model="mock"
    )
    uploaded = await service.upload_document(
        knowledge_base.id,
        filename="notes.md",
        content_type="text/markdown",
        content=b"# Alpha knowledge",
        metadata={},
    )

    await service.delete_document(knowledge_base.id, uploaded.document.id)

    assert vector_store.deleted_documents
    assert await unit_of_work.documents.get(uploaded.document.id) is None


async def test_failed_collection_creation_does_not_persist_knowledge_base() -> None:
    class FailingVectorStore(FakeVectorStore):
        async def ensure_collection(self, name: str, *, dimension: int) -> None:
            raise KnowledgeIndexingError("Qdrant unavailable")

    unit_of_work = InMemoryKnowledgeUnitOfWork()
    service = KnowledgeService(
        unit_of_work,
        TextDocumentProcessor(
            chunk_size=20, chunk_overlap=2, max_upload_bytes=10_000
        ),
        embedding_provider=MockEmbeddingProvider(dimension=8),
        vector_store=FailingVectorStore(),
    )

    with pytest.raises(KnowledgeIndexingError):
        await service.create_knowledge_base(
            name="Docs", description="", embedding_model="mock"
        )

    _, count = await unit_of_work.knowledge_bases.list(offset=0, limit=10)
    assert count == 0
