from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from agentflow.knowledge.domain.entities import (
    Document,
    DocumentChunk,
    KnowledgeBase,
)
from agentflow.knowledge.domain.errors import DuplicateDocumentError
from agentflow.knowledge.infrastructure.models import (
    DocumentChunkModel,
    DocumentModel,
    KnowledgeBaseModel,
)


class SqlAlchemyKnowledgeBaseRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, knowledge_base: KnowledgeBase) -> None:
        self._session.add(self._to_model(knowledge_base))
        await self._session.flush()

    async def get(self, knowledge_base_id: UUID) -> KnowledgeBase | None:
        model = await self._session.get(KnowledgeBaseModel, knowledge_base_id)
        return None if model is None else self._to_entity(model)

    async def list(
        self, *, offset: int, limit: int
    ) -> tuple[Sequence[KnowledgeBase], int]:
        total = await self._session.scalar(
            select(func.count()).select_from(KnowledgeBaseModel)
        )
        models = await self._session.scalars(
            select(KnowledgeBaseModel)
            .order_by(KnowledgeBaseModel.created_at, KnowledgeBaseModel.id)
            .offset(offset)
            .limit(limit)
        )
        return tuple(self._to_entity(model) for model in models), total or 0

    async def update(self, knowledge_base: KnowledgeBase) -> None:
        result = await self._session.execute(
            update(KnowledgeBaseModel)
            .where(KnowledgeBaseModel.id == knowledge_base.id)
            .values(
                name=knowledge_base.name,
                description=knowledge_base.description,
                embedding_model=knowledge_base.embedding_model,
                updated_at=knowledge_base.updated_at,
            )
        )
        if result.rowcount != 1:
            raise ValueError("Knowledge base was not found")

    async def delete(self, knowledge_base_id: UUID) -> bool:
        result = await self._session.execute(
            delete(KnowledgeBaseModel).where(KnowledgeBaseModel.id == knowledge_base_id)
        )
        return result.rowcount == 1

    @staticmethod
    def _to_model(entity: KnowledgeBase) -> KnowledgeBaseModel:
        return KnowledgeBaseModel(
            id=entity.id,
            name=entity.name,
            description=entity.description,
            embedding_model=entity.embedding_model,
            created_at=entity.created_at,
            updated_at=entity.updated_at,
        )

    @staticmethod
    def _to_entity(model: KnowledgeBaseModel) -> KnowledgeBase:
        return KnowledgeBase(
            id=model.id,
            name=model.name,
            description=model.description,
            embedding_model=model.embedding_model,
            created_at=model.created_at,
            updated_at=model.updated_at,
        )


class SqlAlchemyDocumentRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add(self, document: Document) -> None:
        self._session.add(self._to_model(document))
        try:
            await self._session.flush()
        except IntegrityError as error:
            raise DuplicateDocumentError from error

    async def get(self, document_id: UUID) -> Document | None:
        model = await self._session.get(DocumentModel, document_id)
        return None if model is None else self._to_entity(model)

    async def get_by_checksum(
        self, *, knowledge_base_id: UUID, checksum: str
    ) -> Document | None:
        model = await self._session.scalar(
            select(DocumentModel).where(
                DocumentModel.knowledge_base_id == knowledge_base_id,
                DocumentModel.checksum == checksum,
            )
        )
        return None if model is None else self._to_entity(model)

    async def list_for_knowledge_base(
        self, *, knowledge_base_id: UUID, offset: int, limit: int
    ) -> tuple[Sequence[Document], int]:
        filters = (DocumentModel.knowledge_base_id == knowledge_base_id,)
        total = await self._session.scalar(
            select(func.count()).select_from(DocumentModel).where(*filters)
        )
        models = await self._session.scalars(
            select(DocumentModel)
            .where(*filters)
            .order_by(DocumentModel.created_at, DocumentModel.id)
            .offset(offset)
            .limit(limit)
        )
        return tuple(self._to_entity(model) for model in models), total or 0

    async def update(self, document: Document) -> None:
        result = await self._session.execute(
            update(DocumentModel)
            .where(DocumentModel.id == document.id)
            .values(status=document.status, processed_at=document.processed_at)
        )
        if result.rowcount != 1:
            raise ValueError("Document was not found")

    async def delete(self, document_id: UUID) -> bool:
        result = await self._session.execute(
            delete(DocumentModel).where(DocumentModel.id == document_id)
        )
        return result.rowcount == 1

    @staticmethod
    def _to_model(entity: Document) -> DocumentModel:
        return DocumentModel(
            id=entity.id,
            knowledge_base_id=entity.knowledge_base_id,
            filename=entity.filename,
            content_type=entity.content_type,
            status=entity.status,
            checksum=entity.checksum,
            attributes=entity.metadata,
            created_at=entity.created_at,
            processed_at=entity.processed_at,
        )

    @staticmethod
    def _to_entity(model: DocumentModel) -> Document:
        return Document(
            id=model.id,
            knowledge_base_id=model.knowledge_base_id,
            filename=model.filename,
            content_type=model.content_type,
            status=model.status,
            checksum=model.checksum,
            metadata=model.attributes,
            created_at=model.created_at,
            processed_at=model.processed_at,
        )


class SqlAlchemyDocumentChunkRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    async def add_many(self, chunks: Sequence[DocumentChunk]) -> None:
        self._session.add_all(self._to_model(chunk) for chunk in chunks)
        await self._session.flush()

    async def list_for_document(self, document_id: UUID) -> Sequence[DocumentChunk]:
        models = await self._session.scalars(
            select(DocumentChunkModel)
            .where(DocumentChunkModel.document_id == document_id)
            .order_by(DocumentChunkModel.sequence_number)
        )
        return tuple(self._to_entity(model) for model in models)

    async def update_vector_ids(self, chunks: Sequence[DocumentChunk]) -> None:
        for chunk in chunks:
            await self._session.execute(
                update(DocumentChunkModel)
                .where(DocumentChunkModel.id == chunk.id)
                .values(vector_id=chunk.vector_id)
            )

    @staticmethod
    def _to_model(entity: DocumentChunk) -> DocumentChunkModel:
        return DocumentChunkModel(
            id=entity.id,
            document_id=entity.document_id,
            sequence_number=entity.sequence_number,
            content=entity.content,
            token_count=entity.token_count,
            vector_id=entity.vector_id,
            attributes=entity.metadata,
        )

    @staticmethod
    def _to_entity(model: DocumentChunkModel) -> DocumentChunk:
        return DocumentChunk(
            id=model.id,
            document_id=model.document_id,
            sequence_number=model.sequence_number,
            content=model.content,
            token_count=model.token_count,
            vector_id=model.vector_id,
            metadata=model.attributes,
        )
