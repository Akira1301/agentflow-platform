from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any
from uuid import UUID, uuid4

from agentflow.knowledge.domain.errors import (
    DocumentStatusTransitionError,
    KnowledgeValidationError,
)


class DocumentStatus(StrEnum):
    UPLOADED = "uploaded"
    PROCESSING = "processing"
    READY = "ready"
    FAILED = "failed"


@dataclass(slots=True)
class KnowledgeBase:
    id: UUID
    name: str
    description: str
    embedding_model: str
    created_at: datetime
    updated_at: datetime

    def __post_init__(self) -> None:
        self.name = _required(self.name, "Knowledge base name")
        self.embedding_model = _required(self.embedding_model, "Embedding model")

    @classmethod
    def create(
        cls, *, name: str, description: str, embedding_model: str
    ) -> "KnowledgeBase":
        now = datetime.now(UTC)
        return cls(
            id=uuid4(),
            name=name,
            description=description,
            embedding_model=embedding_model,
            created_at=now,
            updated_at=now,
        )

    def update(
        self,
        *,
        name: str | None = None,
        description: str | None = None,
        embedding_model: str | None = None,
    ) -> None:
        if name is not None:
            self.name = _required(name, "Knowledge base name")
        if description is not None:
            self.description = description
        if embedding_model is not None:
            self.embedding_model = _required(embedding_model, "Embedding model")
        self.updated_at = datetime.now(UTC)


@dataclass(slots=True)
class Document:
    id: UUID
    knowledge_base_id: UUID
    filename: str
    content_type: str
    status: DocumentStatus
    checksum: str
    metadata: dict[str, Any]
    created_at: datetime
    processed_at: datetime | None

    def __post_init__(self) -> None:
        self.filename = _required(self.filename, "Filename")
        self.content_type = _required(self.content_type, "Content type")
        if len(self.checksum) != 64:
            raise KnowledgeValidationError("Checksum must be a SHA-256 hex digest")
        self.metadata = dict(self.metadata)

    @classmethod
    def create(
        cls,
        *,
        knowledge_base_id: UUID,
        filename: str,
        content_type: str,
        checksum: str,
        metadata: dict[str, Any],
    ) -> "Document":
        return cls(
            id=uuid4(),
            knowledge_base_id=knowledge_base_id,
            filename=filename,
            content_type=content_type,
            status=DocumentStatus.UPLOADED,
            checksum=checksum,
            metadata=metadata,
            created_at=datetime.now(UTC),
            processed_at=None,
        )

    def start_processing(self) -> None:
        if self.status not in {
            DocumentStatus.UPLOADED,
            DocumentStatus.READY,
            DocumentStatus.FAILED,
        }:
            self._raise_transition(DocumentStatus.PROCESSING)
        self.status = DocumentStatus.PROCESSING

    def mark_ready(self) -> None:
        if self.status is not DocumentStatus.PROCESSING:
            self._raise_transition(DocumentStatus.READY)
        self.status = DocumentStatus.READY
        self.processed_at = datetime.now(UTC)

    def mark_failed(self) -> None:
        if self.status not in {DocumentStatus.UPLOADED, DocumentStatus.PROCESSING}:
            self._raise_transition(DocumentStatus.FAILED)
        self.status = DocumentStatus.FAILED
        self.processed_at = datetime.now(UTC)

    def _raise_transition(self, target: DocumentStatus) -> None:
        raise DocumentStatusTransitionError(
            f"Cannot transition document from {self.status} to {target}"
        )


@dataclass(slots=True)
class DocumentChunk:
    id: UUID
    document_id: UUID
    sequence_number: int
    content: str
    token_count: int
    vector_id: str | None
    metadata: dict[str, Any]

    def __post_init__(self) -> None:
        if self.sequence_number < 1:
            raise KnowledgeValidationError("Chunk sequence number must be positive")
        if not self.content:
            raise KnowledgeValidationError("Chunk content must not be empty")
        if self.token_count < 0:
            raise KnowledgeValidationError("Chunk token count must not be negative")
        self.metadata = dict(self.metadata)

    @classmethod
    def create(
        cls,
        *,
        document_id: UUID,
        sequence_number: int,
        content: str,
        token_count: int,
        metadata: dict[str, Any],
    ) -> "DocumentChunk":
        return cls(
            id=uuid4(),
            document_id=document_id,
            sequence_number=sequence_number,
            content=content,
            token_count=token_count,
            vector_id=None,
            metadata=metadata,
        )


def _required(value: str, label: str) -> str:
    normalized = value.strip()
    if not normalized:
        raise KnowledgeValidationError(f"{label} must not be blank")
    return normalized
