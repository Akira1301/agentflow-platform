from dataclasses import dataclass
from typing import Any, Protocol
from uuid import UUID

from agentflow.knowledge.domain.entities import KnowledgeBase
from agentflow.knowledge.domain.errors import KnowledgeBaseNotFoundError
from agentflow.knowledge.embeddings.provider import EmbeddingProvider
from agentflow.knowledge.vector_store import VectorStore, knowledge_collection_name


class KnowledgeBaseLoader(Protocol):
    async def get(self, knowledge_base_id: UUID) -> KnowledgeBase | None: ...


@dataclass(frozen=True, slots=True)
class KnowledgeSearchHit:
    content: str
    score: float
    document_id: UUID
    chunk_id: UUID
    metadata: dict[str, Any]


class KnowledgeSearchService:
    def __init__(
        self,
        *,
        knowledge_bases: KnowledgeBaseLoader,
        embedding_provider: EmbeddingProvider,
        vector_store: VectorStore,
    ) -> None:
        self._knowledge_bases = knowledge_bases
        self._embedding_provider = embedding_provider
        self._vector_store = vector_store

    async def search(
        self,
        *,
        knowledge_base_id: UUID,
        query: str,
        metadata_filters: dict[str, Any],
        top_k: int,
        score_threshold: float | None,
    ) -> tuple[KnowledgeSearchHit, ...]:
        knowledge_base = await self._knowledge_bases.get(knowledge_base_id)
        if knowledge_base is None:
            raise KnowledgeBaseNotFoundError(knowledge_base_id)
        embedding = await self._embedding_provider.embed(
            (query,), model=knowledge_base.embedding_model
        )
        collection = knowledge_collection_name(str(knowledge_base_id))
        results = await self._vector_store.search(
            collection,
            embedding.vectors[0],
            metadata_filters=metadata_filters,
            top_k=top_k,
            score_threshold=score_threshold,
        )
        return tuple(
            KnowledgeSearchHit(
                content=str(result.payload.get("content", "")),
                score=result.score,
                document_id=UUID(str(result.payload["document_id"])),
                chunk_id=UUID(str(result.payload["chunk_id"])),
                metadata=dict(result.payload.get("metadata", {})),
            )
            for result in results
        )
