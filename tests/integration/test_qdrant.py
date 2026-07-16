import os
from uuid import uuid4

import pytest

from agentflow.knowledge.infrastructure.qdrant import QdrantVectorStore
from agentflow.knowledge.vector_store import VectorRecord

pytestmark = pytest.mark.integration


async def test_qdrant_upsert_search_filter_threshold_and_delete() -> None:
    qdrant_url = os.getenv("AGENTFLOW_QDRANT_URL")
    if qdrant_url is None:
        pytest.skip("AGENTFLOW_QDRANT_URL is not configured")
    store = QdrantVectorStore(url=qdrant_url)
    collection = f"test_{uuid4().hex}"
    document_id = str(uuid4())
    other_document_id = str(uuid4())
    try:
        await store.ensure_collection(collection, dimension=3)
        records = (
            VectorRecord(
                id=str(uuid4()),
                vector=(1.0, 0.0, 0.0),
                payload={
                    "document_id": document_id,
                    "chunk_id": str(uuid4()),
                    "content": "alpha platform",
                    "metadata": {"team": "platform"},
                },
            ),
            VectorRecord(
                id=str(uuid4()),
                vector=(0.0, 1.0, 0.0),
                payload={
                    "document_id": other_document_id,
                    "chunk_id": str(uuid4()),
                    "content": "beta analytics",
                    "metadata": {"team": "analytics"},
                },
            ),
        )
        await store.upsert(collection, records)
        await store.upsert(collection, records)

        results = await store.search(
            collection,
            (1.0, 0.0, 0.0),
            metadata_filters={"team": "platform"},
            top_k=1,
            score_threshold=0.8,
        )
        assert len(results) == 1
        assert results[0].payload["document_id"] == document_id
        assert results[0].score >= 0.8

        await store.delete_document(collection, document_id)
        remaining = await store.search(
            collection,
            (1.0, 0.0, 0.0),
            metadata_filters={"team": "platform"},
            top_k=5,
            score_threshold=None,
        )
        assert remaining == ()
    finally:
        await store.delete_collection(collection)
        await store.close()
