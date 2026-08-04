from collections.abc import AsyncIterator
from uuid import uuid4

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from agentflow.knowledge.api.dependencies import get_knowledge_service
from agentflow.knowledge.application.service import KnowledgeService
from agentflow.knowledge.processing import TextDocumentProcessor
from tests.knowledge_fakes import InMemoryKnowledgeUnitOfWork


@pytest.fixture
async def knowledge_client(app: FastAPI) -> AsyncIterator[AsyncClient]:
    unit_of_work = InMemoryKnowledgeUnitOfWork()
    service = KnowledgeService(
        unit_of_work,
        TextDocumentProcessor(chunk_size=12, chunk_overlap=3, max_upload_bytes=10_000),
    )
    app.dependency_overrides[get_knowledge_service] = lambda: service
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://test",
        headers={"Authorization": "Bearer development-api-token"},
    ) as client:
        yield client
    app.dependency_overrides.clear()


async def create_knowledge_base(client: AsyncClient) -> dict:
    response = await client.post(
        "/api/v1/knowledge-bases",
        json={
            "name": "Project docs",
            "description": "Internal documentation",
            "embedding_model": "text-embedding-3-small",
        },
    )
    assert response.status_code == 201
    return response.json()


async def test_knowledge_base_crud_and_pagination(
    knowledge_client: AsyncClient,
) -> None:
    created = await create_knowledge_base(knowledge_client)

    fetched = await knowledge_client.get(f"/api/v1/knowledge-bases/{created['id']}")
    assert fetched.status_code == 200
    assert fetched.json() == created

    listed = await knowledge_client.get(
        "/api/v1/knowledge-bases", params={"offset": 0, "limit": 10}
    )
    assert listed.json()["total"] == 1

    updated = await knowledge_client.patch(
        f"/api/v1/knowledge-bases/{created['id']}",
        json={"name": "Updated docs"},
    )
    assert updated.status_code == 200
    assert updated.json()["name"] == "Updated docs"

    deleted = await knowledge_client.delete(f"/api/v1/knowledge-bases/{created['id']}")
    assert deleted.status_code == 204
    missing = await knowledge_client.get(f"/api/v1/knowledge-bases/{created['id']}")
    assert missing.status_code == 404


async def test_upload_txt_stores_metadata_and_chunks(
    knowledge_client: AsyncClient,
) -> None:
    knowledge_base = await create_knowledge_base(knowledge_client)
    url = f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents"

    uploaded = await knowledge_client.post(
        url,
        files={"file": ("notes.txt", b"one two three four five", "text/plain")},
        data={"metadata": '{"source":"manual","language":"en"}'},
    )

    assert uploaded.status_code == 201
    document = uploaded.json()
    assert document["status"] == "ready"
    assert document["metadata"] == {"source": "manual", "language": "en"}
    assert len(document["checksum"]) == 64
    chunks = await knowledge_client.get(f"{url}/{document['id']}/chunks")
    assert chunks.status_code == 200
    items = chunks.json()["items"]
    assert len(items) == 3
    assert items[0]["sequence_number"] == 1
    assert items[0]["vector_id"] is None
    assert items[1]["metadata"]["start_char"] == 9


async def test_upload_markdown_and_list_documents(
    knowledge_client: AsyncClient,
) -> None:
    knowledge_base = await create_knowledge_base(knowledge_client)
    url = f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents"
    response = await knowledge_client.post(
        url,
        files={"file": ("guide.md", b"# Guide\n\nMarkdown body", "text/markdown")},
        data={"metadata": "{}"},
    )
    assert response.status_code == 201

    listed = await knowledge_client.get(url)
    assert listed.status_code == 200
    assert listed.json()["total"] == 1
    assert listed.json()["items"][0]["filename"] == "guide.md"


async def test_rejects_duplicate_document(knowledge_client: AsyncClient) -> None:
    knowledge_base = await create_knowledge_base(knowledge_client)
    url = f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents"
    request = {
        "files": {"file": ("same.txt", b"same content", "text/plain")},
        "data": {"metadata": "{}"},
    }
    assert (await knowledge_client.post(url, **request)).status_code == 201

    duplicate = await knowledge_client.post(url, **request)

    assert duplicate.status_code == 409
    assert duplicate.json()["error"]["code"] == "duplicate_document"


async def test_invalid_document_is_marked_failed(
    knowledge_client: AsyncClient,
) -> None:
    knowledge_base = await create_knowledge_base(knowledge_client)
    url = f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents"

    invalid = await knowledge_client.post(
        url,
        files={"file": ("archive.pdf", b"not a pdf", "application/pdf")},
        data={"metadata": "{}"},
    )
    assert invalid.status_code == 422

    listed = await knowledge_client.get(url)
    assert listed.json()["items"][0]["status"] == "failed"


async def test_document_and_metadata_validation_errors(
    knowledge_client: AsyncClient,
) -> None:
    missing_url = f"/api/v1/knowledge-bases/{uuid4()}/documents"
    missing = await knowledge_client.post(
        missing_url,
        files={"file": ("notes.txt", b"text", "text/plain")},
        data={"metadata": "{}"},
    )
    assert missing.status_code == 404

    knowledge_base = await create_knowledge_base(knowledge_client)
    invalid_metadata = await knowledge_client.post(
        f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents",
        files={"file": ("notes.txt", b"text", "text/plain")},
        data={"metadata": "[]"},
    )
    assert invalid_metadata.status_code == 422


async def test_upload_is_rejected_before_reading_unbounded_content(
    knowledge_client: AsyncClient,
    app: FastAPI,
) -> None:
    app.state.settings.knowledge_max_upload_bytes = 1024
    knowledge_base = await create_knowledge_base(knowledge_client)

    response = await knowledge_client.post(
        f"/api/v1/knowledge-bases/{knowledge_base['id']}/documents",
        files={"file": ("large.txt", b"x" * 1025, "text/plain")},
        data={"metadata": "{}"},
    )

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "validation_error"
