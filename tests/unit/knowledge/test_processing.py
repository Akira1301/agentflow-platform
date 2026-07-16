import hashlib
from uuid import uuid4

import pytest

from agentflow.knowledge.domain.errors import KnowledgeValidationError
from agentflow.knowledge.processing import TextDocumentProcessor


def processor(*, chunk_size: int = 4, chunk_overlap: int = 1) -> TextDocumentProcessor:
    return TextDocumentProcessor(
        chunk_size=chunk_size,
        chunk_overlap=chunk_overlap,
        max_upload_bytes=1024,
    )


def test_chunking_preserves_order_and_overlap() -> None:
    chunks = processor().split("abcdefghij")

    assert [chunk.content for chunk in chunks] == ["abcd", "defg", "ghij"]
    assert [chunk.sequence_number for chunk in chunks] == [1, 2, 3]
    assert [(chunk.start_char, chunk.end_char) for chunk in chunks] == [
        (0, 4),
        (3, 7),
        (6, 10),
    ]


def test_chunking_calculates_token_count_and_metadata() -> None:
    chunks = processor(chunk_size=20, chunk_overlap=2).build_chunks(
        document_id=uuid4(), text="one two\nthree"
    )

    assert len(chunks) == 1
    assert chunks[0].token_count == 3
    assert chunks[0].metadata == {"start_char": 0, "end_char": 13}
    assert chunks[0].vector_id is None


def test_extracts_utf8_txt_and_markdown_with_bom() -> None:
    text_processor = processor(chunk_size=20)

    assert (
        text_processor.extract_text(filename="notes.txt", content="Привет".encode())
        == "Привет"
    )
    assert (
        text_processor.extract_text(
            filename="README.md", content=b"\xef\xbb\xbf# Header"
        )
        == "# Header"
    )


@pytest.mark.parametrize(
    ("filename", "content"),
    [("document.pdf", b"text"), ("document.txt", b"\xff"), ("empty.md", b"  ")],
)
def test_rejects_unsupported_invalid_or_empty_files(
    filename: str, content: bytes
) -> None:
    with pytest.raises(KnowledgeValidationError):
        processor().extract_text(filename=filename, content=content)


def test_calculates_sha256_checksum() -> None:
    content = b"same document"
    assert processor().checksum(content) == hashlib.sha256(content).hexdigest()


@pytest.mark.parametrize("chunk_overlap", [-1, 4, 5])
def test_rejects_invalid_overlap(chunk_overlap: int) -> None:
    with pytest.raises(ValueError):
        processor(chunk_overlap=chunk_overlap)
