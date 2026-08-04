from dataclasses import dataclass
from typing import Any
from uuid import UUID

from agentflow.knowledge.domain.entities import (
    Document,
    DocumentChunk,
    KnowledgeBase,
)
from agentflow.knowledge.domain.errors import (
    DocumentNotFoundError,
    DuplicateDocumentError,
    KnowledgeBaseNotFoundError,
    KnowledgeIndexingError,
    KnowledgeValidationError,
)
from agentflow.knowledge.domain.repository import KnowledgeUnitOfWork
from agentflow.knowledge.embeddings.provider import EmbeddingProvider
from agentflow.knowledge.processing import TextDocumentProcessor
from agentflow.knowledge.vector_store import (
    VectorRecord,
    VectorStore,
    knowledge_collection_name,
)


@dataclass(frozen=True, slots=True)
class KnowledgeBasePage:
    items: tuple[KnowledgeBase, ...]
    total: int
    offset: int
    limit: int


@dataclass(frozen=True, slots=True)
class DocumentPage:
    items: tuple[Document, ...]
    total: int
    offset: int
    limit: int


@dataclass(frozen=True, slots=True)
class ProcessedDocument:
    document: Document
    chunks: tuple[DocumentChunk, ...]


class KnowledgeService:
    def __init__(
        self,
        unit_of_work: KnowledgeUnitOfWork,
        processor: TextDocumentProcessor,
        embedding_provider: EmbeddingProvider | None = None,
        vector_store: VectorStore | None = None,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._processor = processor
        self._embedding_provider = embedding_provider
        self._vector_store = vector_store

    async def create_knowledge_base(
        self, *, name: str, description: str, embedding_model: str
    ) -> KnowledgeBase:
        knowledge_base = KnowledgeBase.create(
            name=name,
            description=description,
            embedding_model=embedding_model,
        )
        collection_name = knowledge_collection_name(str(knowledge_base.id))
        if self._vector_store is not None and self._embedding_provider is not None:
            await self._vector_store.ensure_collection(
                collection_name,
                dimension=self._embedding_provider.dimension,
            )
        try:
            async with self._unit_of_work as unit_of_work:
                await unit_of_work.knowledge_bases.add(knowledge_base)
                await unit_of_work.commit()
        except Exception:
            if self._vector_store is not None and self._embedding_provider is not None:
                await self._vector_store.delete_collection(collection_name)
            raise
        return knowledge_base

    async def get_knowledge_base(self, knowledge_base_id: UUID) -> KnowledgeBase:
        async with self._unit_of_work as unit_of_work:
            return await self._get_knowledge_base(unit_of_work, knowledge_base_id)

    async def list_knowledge_bases(
        self, *, offset: int, limit: int
    ) -> KnowledgeBasePage:
        async with self._unit_of_work as unit_of_work:
            items, total = await unit_of_work.knowledge_bases.list(
                offset=offset, limit=limit
            )
        return KnowledgeBasePage(tuple(items), total, offset, limit)

    async def update_knowledge_base(
        self,
        knowledge_base_id: UUID,
        *,
        name: str | None = None,
        description: str | None = None,
        embedding_model: str | None = None,
    ) -> KnowledgeBase:
        async with self._unit_of_work as unit_of_work:
            knowledge_base = await self._get_knowledge_base(
                unit_of_work, knowledge_base_id
            )
            knowledge_base.update(
                name=name,
                description=description,
                embedding_model=embedding_model,
            )
            await unit_of_work.knowledge_bases.update(knowledge_base)
            await unit_of_work.commit()
        return knowledge_base

    async def delete_knowledge_base(self, knowledge_base_id: UUID) -> None:
        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            if self._vector_store is not None:
                await self._vector_store.delete_collection(
                    knowledge_collection_name(str(knowledge_base_id))
                )
            await unit_of_work.knowledge_bases.delete(knowledge_base_id)
            await unit_of_work.commit()

    async def upload_document(
        self,
        knowledge_base_id: UUID,
        *,
        filename: str,
        content_type: str,
        content: bytes,
        metadata: dict[str, Any],
    ) -> ProcessedDocument:
        safe_filename = filename.replace("\\", "/").rsplit("/", maxsplit=1)[-1]
        if not safe_filename:
            raise KnowledgeValidationError("Filename must not be blank")
        checksum = self._processor.checksum(content)

        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            duplicate = await unit_of_work.documents.get_by_checksum(
                knowledge_base_id=knowledge_base_id, checksum=checksum
            )
            if duplicate is not None:
                raise DuplicateDocumentError

            document = Document.create(
                knowledge_base_id=knowledge_base_id,
                filename=safe_filename,
                content_type=content_type or "application/octet-stream",
                checksum=checksum,
                metadata=metadata,
            )
            await unit_of_work.documents.add(document)
            await unit_of_work.commit()

            document.start_processing()
            await unit_of_work.documents.update(document)
            await unit_of_work.commit()

            try:
                text = self._processor.extract_text(
                    filename=safe_filename, content=content
                )
                chunks = self._processor.build_chunks(
                    document_id=document.id, text=text
                )
            except KnowledgeValidationError:
                document.mark_failed()
                await unit_of_work.documents.update(document)
                await unit_of_work.commit()
                raise

            await unit_of_work.chunks.add_many(chunks)
            await unit_of_work.commit()
            try:
                await self._index_chunks(
                    knowledge_base=await self._get_knowledge_base(
                        unit_of_work, knowledge_base_id
                    ),
                    document=document,
                    chunks=chunks,
                )
                await unit_of_work.chunks.update_vector_ids(chunks)
                document.mark_ready()
                await unit_of_work.documents.update(document)
                await unit_of_work.commit()
            except KnowledgeIndexingError:
                document.mark_failed()
                await unit_of_work.documents.update(document)
                await unit_of_work.commit()
                raise
        return ProcessedDocument(document=document, chunks=chunks)

    async def reindex_document(
        self, knowledge_base_id: UUID, document_id: UUID
    ) -> ProcessedDocument:
        async with self._unit_of_work as unit_of_work:
            knowledge_base = await self._get_knowledge_base(
                unit_of_work, knowledge_base_id
            )
            document = await self._get_document(
                unit_of_work, knowledge_base_id, document_id
            )
            chunks = tuple(await unit_of_work.chunks.list_for_document(document_id))
            if not chunks:
                raise KnowledgeIndexingError("Document has no chunks to index")
            document.start_processing()
            await unit_of_work.documents.update(document)
            await unit_of_work.commit()
            try:
                await self._index_chunks(
                    knowledge_base=knowledge_base,
                    document=document,
                    chunks=chunks,
                )
                await unit_of_work.chunks.update_vector_ids(chunks)
                document.mark_ready()
                await unit_of_work.documents.update(document)
                await unit_of_work.commit()
            except KnowledgeIndexingError:
                document.mark_failed()
                await unit_of_work.documents.update(document)
                await unit_of_work.commit()
                raise
        return ProcessedDocument(document=document, chunks=chunks)

    async def delete_document(self, knowledge_base_id: UUID, document_id: UUID) -> None:
        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            await self._get_document(unit_of_work, knowledge_base_id, document_id)
            if self._vector_store is not None:
                await self._vector_store.delete_document(
                    knowledge_collection_name(str(knowledge_base_id)),
                    str(document_id),
                )
            await unit_of_work.documents.delete(document_id)
            await unit_of_work.commit()

    async def list_documents(
        self, knowledge_base_id: UUID, *, offset: int, limit: int
    ) -> DocumentPage:
        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            items, total = await unit_of_work.documents.list_for_knowledge_base(
                knowledge_base_id=knowledge_base_id,
                offset=offset,
                limit=limit,
            )
        return DocumentPage(tuple(items), total, offset, limit)

    async def get_document(
        self, knowledge_base_id: UUID, document_id: UUID
    ) -> Document:
        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            return await self._get_document(
                unit_of_work, knowledge_base_id, document_id
            )

    async def list_chunks(
        self, knowledge_base_id: UUID, document_id: UUID
    ) -> tuple[DocumentChunk, ...]:
        async with self._unit_of_work as unit_of_work:
            await self._get_knowledge_base(unit_of_work, knowledge_base_id)
            await self._get_document(unit_of_work, knowledge_base_id, document_id)
            chunks = await unit_of_work.chunks.list_for_document(document_id)
        return tuple(chunks)

    @staticmethod
    async def _get_knowledge_base(
        unit_of_work: KnowledgeUnitOfWork, knowledge_base_id: UUID
    ) -> KnowledgeBase:
        knowledge_base = await unit_of_work.knowledge_bases.get(knowledge_base_id)
        if knowledge_base is None:
            raise KnowledgeBaseNotFoundError(knowledge_base_id)
        return knowledge_base

    @staticmethod
    async def _get_document(
        unit_of_work: KnowledgeUnitOfWork,
        knowledge_base_id: UUID,
        document_id: UUID,
    ) -> Document:
        document = await unit_of_work.documents.get(document_id)
        if document is None or document.knowledge_base_id != knowledge_base_id:
            raise DocumentNotFoundError(document_id)
        return document

    async def _index_chunks(
        self,
        *,
        knowledge_base: KnowledgeBase,
        document: Document,
        chunks: tuple[DocumentChunk, ...],
    ) -> None:
        if self._embedding_provider is None or self._vector_store is None:
            return
        result = await self._embedding_provider.embed(
            tuple(chunk.content for chunk in chunks),
            model=knowledge_base.embedding_model,
        )
        if len(result.vectors) != len(chunks):
            raise KnowledgeIndexingError("Embedding count does not match chunk count")
        collection = knowledge_collection_name(str(knowledge_base.id))
        await self._vector_store.ensure_collection(
            collection, dimension=self._embedding_provider.dimension
        )
        records = []
        for chunk, vector in zip(chunks, result.vectors, strict=True):
            chunk.vector_id = str(chunk.id)
            records.append(
                VectorRecord(
                    id=chunk.vector_id,
                    vector=vector,
                    payload={
                        "knowledge_base_id": str(knowledge_base.id),
                        "document_id": str(document.id),
                        "chunk_id": str(chunk.id),
                        "content": chunk.content,
                        "sequence_number": chunk.sequence_number,
                        "metadata": {**document.metadata, **chunk.metadata},
                    },
                )
            )
        await self._vector_store.upsert(collection, tuple(records))
