import os
from collections.abc import AsyncIterator

import pytest

from agentflow.infrastructure.database.connection import Database
from agentflow.knowledge.application.service import KnowledgeService
from agentflow.knowledge.domain.entities import DocumentStatus
from agentflow.knowledge.domain.errors import DuplicateDocumentError
from agentflow.knowledge.infrastructure.models import (
    DocumentChunkModel,
    DocumentModel,
    KnowledgeBaseModel,
)
from agentflow.knowledge.infrastructure.unit_of_work import (
    SqlAlchemyKnowledgeUnitOfWork,
)
from agentflow.knowledge.processing import TextDocumentProcessor

pytestmark = pytest.mark.integration


@pytest.fixture
async def knowledge_database() -> AsyncIterator[Database]:
    database_url = os.getenv("AGENTFLOW_TEST_DATABASE_URL")
    if database_url is None:
        pytest.skip("AGENTFLOW_TEST_DATABASE_URL is not configured")

    database = Database(database_url)
    async with database.engine.begin() as connection:
        await connection.run_sync(DocumentChunkModel.__table__.drop, checkfirst=True)
        await connection.run_sync(DocumentModel.__table__.drop, checkfirst=True)
        await connection.run_sync(KnowledgeBaseModel.__table__.drop, checkfirst=True)
        await connection.run_sync(KnowledgeBaseModel.__table__.create)
        await connection.run_sync(DocumentModel.__table__.create)
        await connection.run_sync(DocumentChunkModel.__table__.create)
    try:
        yield database
    finally:
        async with database.engine.begin() as connection:
            await connection.run_sync(
                DocumentChunkModel.__table__.drop, checkfirst=True
            )
            await connection.run_sync(DocumentModel.__table__.drop, checkfirst=True)
            await connection.run_sync(
                KnowledgeBaseModel.__table__.drop, checkfirst=True
            )
        await database.close()


async def test_persists_document_chunks_metadata_and_prevents_duplicates(
    knowledge_database: Database,
) -> None:
    async with knowledge_database.session_factory() as session:
        knowledge_service = KnowledgeService(
            SqlAlchemyKnowledgeUnitOfWork(session),
            TextDocumentProcessor(
                chunk_size=10, chunk_overlap=2, max_upload_bytes=10_000
            ),
        )
        knowledge_base = await knowledge_service.create_knowledge_base(
            name="Docs", description="", embedding_model="embedding-model"
        )
        result = await knowledge_service.upload_document(
            knowledge_base.id,
            filename="notes.txt",
            content_type="text/plain",
            content=b"one two three four",
            metadata={"source": "test"},
        )

        assert result.document.status is DocumentStatus.READY
        assert result.document.metadata == {"source": "test"}
        stored_chunks = await knowledge_service.list_chunks(
            knowledge_base.id, result.document.id
        )
        assert len(stored_chunks) == len(result.chunks)
        assert stored_chunks[0].metadata == {"start_char": 0, "end_char": 10}

        with pytest.raises(DuplicateDocumentError):
            await knowledge_service.upload_document(
                knowledge_base.id,
                filename="renamed.txt",
                content_type="text/plain",
                content=b"one two three four",
                metadata={},
            )
