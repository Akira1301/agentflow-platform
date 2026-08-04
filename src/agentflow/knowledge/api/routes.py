import json
from typing import Annotated, Any
from uuid import UUID

from fastapi import (
    APIRouter,
    Depends,
    File,
    Form,
    Query,
    Request,
    Response,
    UploadFile,
    status,
)

from agentflow.knowledge.api.dependencies import get_knowledge_service
from agentflow.knowledge.api.schemas import (
    DocumentChunkListResponse,
    DocumentChunkResponse,
    DocumentListResponse,
    DocumentResponse,
    KnowledgeBaseCreate,
    KnowledgeBaseListResponse,
    KnowledgeBaseResponse,
    KnowledgeBaseUpdate,
)
from agentflow.knowledge.application.service import KnowledgeService
from agentflow.knowledge.domain.errors import KnowledgeValidationError

router = APIRouter(prefix="/api/v1/knowledge-bases", tags=["knowledge"])
Service = Annotated[KnowledgeService, Depends(get_knowledge_service)]


@router.post("", response_model=KnowledgeBaseResponse, status_code=201)
async def create_knowledge_base(
    body: KnowledgeBaseCreate, service: Service
) -> KnowledgeBaseResponse:
    knowledge_base = await service.create_knowledge_base(**body.model_dump())
    return KnowledgeBaseResponse.model_validate(knowledge_base)


@router.get("", response_model=KnowledgeBaseListResponse)
async def list_knowledge_bases(
    service: Service,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> KnowledgeBaseListResponse:
    page = await service.list_knowledge_bases(offset=offset, limit=limit)
    return KnowledgeBaseListResponse(
        items=[KnowledgeBaseResponse.model_validate(item) for item in page.items],
        total=page.total,
        offset=page.offset,
        limit=page.limit,
    )


@router.get("/{knowledge_base_id}", response_model=KnowledgeBaseResponse)
async def get_knowledge_base(
    knowledge_base_id: UUID, service: Service
) -> KnowledgeBaseResponse:
    item = await service.get_knowledge_base(knowledge_base_id)
    return KnowledgeBaseResponse.model_validate(item)


@router.patch("/{knowledge_base_id}", response_model=KnowledgeBaseResponse)
async def update_knowledge_base(
    knowledge_base_id: UUID,
    body: KnowledgeBaseUpdate,
    service: Service,
) -> KnowledgeBaseResponse:
    changes = body.model_dump(exclude_unset=True)
    item = await service.update_knowledge_base(knowledge_base_id, **changes)
    return KnowledgeBaseResponse.model_validate(item)


@router.delete("/{knowledge_base_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_knowledge_base(knowledge_base_id: UUID, service: Service) -> Response:
    await service.delete_knowledge_base(knowledge_base_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.post(
    "/{knowledge_base_id}/documents",
    response_model=DocumentResponse,
    status_code=status.HTTP_201_CREATED,
)
async def upload_document(
    knowledge_base_id: UUID,
    service: Service,
    request: Request,
    file: Annotated[UploadFile, File()],
    metadata: Annotated[str, Form()] = "{}",
) -> DocumentResponse:
    parsed_metadata = _parse_metadata(metadata)
    content = await _read_limited_upload(
        file, request.app.state.settings.knowledge_max_upload_bytes
    )
    result = await service.upload_document(
        knowledge_base_id,
        filename=file.filename or "",
        content_type=file.content_type or "application/octet-stream",
        content=content,
        metadata=parsed_metadata,
    )
    return DocumentResponse.model_validate(result.document)


@router.get("/{knowledge_base_id}/documents", response_model=DocumentListResponse)
async def list_documents(
    knowledge_base_id: UUID,
    service: Service,
    offset: Annotated[int, Query(ge=0)] = 0,
    limit: Annotated[int, Query(ge=1, le=100)] = 20,
) -> DocumentListResponse:
    page = await service.list_documents(knowledge_base_id, offset=offset, limit=limit)
    return DocumentListResponse(
        items=[DocumentResponse.model_validate(item) for item in page.items],
        total=page.total,
        offset=page.offset,
        limit=page.limit,
    )


@router.get(
    "/{knowledge_base_id}/documents/{document_id}",
    response_model=DocumentResponse,
)
async def get_document(
    knowledge_base_id: UUID, document_id: UUID, service: Service
) -> DocumentResponse:
    document = await service.get_document(knowledge_base_id, document_id)
    return DocumentResponse.model_validate(document)


@router.post(
    "/{knowledge_base_id}/documents/{document_id}/reindex",
    response_model=DocumentResponse,
)
async def reindex_document(
    knowledge_base_id: UUID, document_id: UUID, service: Service
) -> DocumentResponse:
    result = await service.reindex_document(knowledge_base_id, document_id)
    return DocumentResponse.model_validate(result.document)


@router.delete(
    "/{knowledge_base_id}/documents/{document_id}",
    status_code=status.HTTP_204_NO_CONTENT,
)
async def delete_document(
    knowledge_base_id: UUID, document_id: UUID, service: Service
) -> Response:
    await service.delete_document(knowledge_base_id, document_id)
    return Response(status_code=status.HTTP_204_NO_CONTENT)


@router.get(
    "/{knowledge_base_id}/documents/{document_id}/chunks",
    response_model=DocumentChunkListResponse,
)
async def list_document_chunks(
    knowledge_base_id: UUID, document_id: UUID, service: Service
) -> DocumentChunkListResponse:
    chunks = await service.list_chunks(knowledge_base_id, document_id)
    return DocumentChunkListResponse(
        items=[DocumentChunkResponse.model_validate(chunk) for chunk in chunks]
    )


def _parse_metadata(value: str) -> dict[str, Any]:
    try:
        metadata = json.loads(value)
    except json.JSONDecodeError as error:
        raise KnowledgeValidationError(
            "Document metadata must be valid JSON"
        ) from error
    if not isinstance(metadata, dict):
        raise KnowledgeValidationError("Document metadata must be a JSON object")
    return metadata


async def _read_limited_upload(file: UploadFile, max_bytes: int) -> bytes:
    content = bytearray()
    while len(content) <= max_bytes:
        chunk = await file.read(min(64 * 1024, max_bytes + 1 - len(content)))
        if not chunk:
            return bytes(content)
        content.extend(chunk)
    raise KnowledgeValidationError(
        f"Document exceeds the maximum upload size of {max_bytes} bytes"
    )
