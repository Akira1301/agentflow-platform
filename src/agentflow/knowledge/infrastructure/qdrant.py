from typing import Any

from qdrant_client import AsyncQdrantClient, models

from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.knowledge.vector_store import (
    VectorRecord,
    VectorSearchResult,
    VectorStore,
)


class QdrantVectorStore(VectorStore):
    def __init__(
        self,
        *,
        url: str,
        api_key: str | None = None,
        timeout_seconds: float = 10,
        client: AsyncQdrantClient | None = None,
    ) -> None:
        self._client = client or AsyncQdrantClient(
            url=url, api_key=api_key, timeout=timeout_seconds
        )

    async def ensure_collection(self, name: str, *, dimension: int) -> None:
        try:
            if await self._client.collection_exists(name):
                collection = await self._client.get_collection(name)
                vectors = collection.config.params.vectors
                size = getattr(vectors, "size", None)
                if size is not None and size != dimension:
                    raise KnowledgeIndexingError(
                        f"Collection {name} has vector size {size}, "
                        f"expected {dimension}"
                    )
                return
            await self._client.create_collection(
                collection_name=name,
                vectors_config=models.VectorParams(
                    size=dimension, distance=models.Distance.COSINE
                ),
            )
        except KnowledgeIndexingError:
            raise
        except Exception as error:
            # A concurrent creator may win between exists and create.
            try:
                if await self._client.collection_exists(name):
                    return
            except Exception:
                pass
            raise KnowledgeIndexingError(
                "Could not create Qdrant collection"
            ) from error

    async def delete_collection(self, name: str) -> None:
        try:
            if await self._client.collection_exists(name):
                await self._client.delete_collection(name)
        except Exception as error:
            raise KnowledgeIndexingError(
                "Could not delete Qdrant collection"
            ) from error

    async def upsert(self, name: str, records: tuple[VectorRecord, ...]) -> None:
        if not records:
            return
        try:
            await self._client.upsert(
                collection_name=name,
                wait=True,
                points=[
                    models.PointStruct(
                        id=record.id,
                        vector=list(record.vector),
                        payload=record.payload,
                    )
                    for record in records
                ],
            )
        except Exception as error:
            raise KnowledgeIndexingError("Could not index vectors in Qdrant") from error

    async def delete_document(self, name: str, document_id: str) -> None:
        try:
            if not await self._client.collection_exists(name):
                return
            await self._client.delete(
                collection_name=name,
                wait=True,
                points_selector=models.FilterSelector(
                    filter=models.Filter(
                        must=[
                            models.FieldCondition(
                                key="document_id",
                                match=models.MatchValue(value=document_id),
                            )
                        ]
                    )
                ),
            )
        except Exception as error:
            raise KnowledgeIndexingError("Could not delete document vectors") from error

    async def search(
        self,
        name: str,
        vector: tuple[float, ...],
        *,
        metadata_filters: dict[str, Any],
        top_k: int,
        score_threshold: float | None,
    ) -> tuple[VectorSearchResult, ...]:
        conditions = [
            models.FieldCondition(
                key=f"metadata.{key}", match=models.MatchValue(value=value)
            )
            for key, value in metadata_filters.items()
        ]
        try:
            response = await self._client.query_points(
                collection_name=name,
                query=list(vector),
                query_filter=models.Filter(must=conditions) if conditions else None,
                limit=top_k,
                score_threshold=score_threshold,
                with_payload=True,
            )
        except Exception as error:
            raise KnowledgeIndexingError("Qdrant similarity search failed") from error
        return tuple(
            VectorSearchResult(
                id=str(point.id),
                score=point.score,
                payload=dict(point.payload or {}),
            )
            for point in response.points
        )

    async def close(self) -> None:
        await self._client.close()
