import hashlib
import re
from dataclasses import dataclass
from pathlib import PurePath
from uuid import UUID, uuid5

from agentflow.knowledge.domain.entities import DocumentChunk
from agentflow.knowledge.domain.errors import KnowledgeValidationError

SUPPORTED_EXTENSIONS = frozenset({".txt", ".md", ".markdown"})


@dataclass(frozen=True, slots=True)
class TextChunk:
    sequence_number: int
    content: str
    token_count: int
    start_char: int
    end_char: int


class TextDocumentProcessor:
    def __init__(
        self, *, chunk_size: int, chunk_overlap: int, max_upload_bytes: int
    ) -> None:
        if chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        if not 0 <= chunk_overlap < chunk_size:
            raise ValueError("chunk_overlap must be between zero and chunk_size")
        if max_upload_bytes < 1:
            raise ValueError("max_upload_bytes must be positive")
        self._chunk_size = chunk_size
        self._chunk_overlap = chunk_overlap
        self._max_upload_bytes = max_upload_bytes

    @staticmethod
    def checksum(content: bytes) -> str:
        return hashlib.sha256(content).hexdigest()

    def extract_text(self, *, filename: str, content: bytes) -> str:
        extension = PurePath(filename).suffix.casefold()
        if extension not in SUPPORTED_EXTENSIONS:
            raise KnowledgeValidationError("Only TXT and Markdown files are supported")
        if len(content) > self._max_upload_bytes:
            raise KnowledgeValidationError("Document exceeds the upload size limit")
        try:
            text = content.decode("utf-8-sig")
        except UnicodeDecodeError as error:
            raise KnowledgeValidationError(
                "Document must contain UTF-8 text"
            ) from error
        if not text.strip():
            raise KnowledgeValidationError("Document text must not be empty")
        return text

    def split(self, text: str) -> tuple[TextChunk, ...]:
        if not text:
            raise KnowledgeValidationError("Document text must not be empty")
        chunks: list[TextChunk] = []
        start = 0
        while start < len(text):
            end = min(start + self._chunk_size, len(text))
            content = text[start:end]
            chunks.append(
                TextChunk(
                    sequence_number=len(chunks) + 1,
                    content=content,
                    token_count=len(re.findall(r"\S+", content)),
                    start_char=start,
                    end_char=end,
                )
            )
            if end == len(text):
                break
            start = end - self._chunk_overlap
        return tuple(chunks)

    def build_chunks(
        self, *, document_id: UUID, text: str
    ) -> tuple[DocumentChunk, ...]:
        chunks = []
        for chunk in self.split(text):
            entity = DocumentChunk.create(
                document_id=document_id,
                sequence_number=chunk.sequence_number,
                content=chunk.content,
                token_count=chunk.token_count,
                metadata={"start_char": chunk.start_char, "end_char": chunk.end_char},
            )
            entity.id = uuid5(document_id, f"chunk:{chunk.sequence_number}")
            chunks.append(entity)
        return tuple(chunks)
