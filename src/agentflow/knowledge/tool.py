from typing import Any, Protocol
from uuid import UUID

from pydantic import BaseModel, Field, field_validator

from agentflow.knowledge.application.search import KnowledgeSearchHit
from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.tools.exceptions import ToolTransientError


class SearchKnowledgeInput(BaseModel):
    knowledge_base_id: UUID
    query: str = Field(min_length=1, max_length=4000)
    metadata_filters: dict[str, str | int | bool] = Field(default_factory=dict)
    top_k: int = Field(default=5, ge=1, le=20)
    score_threshold: float | None = Field(default=None, ge=0, le=1)

    @field_validator("query")
    @classmethod
    def normalize_query(cls, value: str) -> str:
        value = value.strip()
        if not value:
            raise ValueError("query must not be blank")
        return value


class SearchKnowledgeCitation(BaseModel):
    document_id: UUID
    chunk_id: UUID


class SearchKnowledgeHit(BaseModel):
    content: str
    score: float
    document_id: UUID
    chunk_id: UUID
    metadata: dict[str, Any]
    citation: SearchKnowledgeCitation


class SearchKnowledgeOutput(BaseModel):
    results: list[SearchKnowledgeHit]


class KnowledgeSearchBackend(Protocol):
    async def search(
        self,
        *,
        knowledge_base_id: UUID,
        query: str,
        metadata_filters: dict[str, Any],
        top_k: int,
        score_threshold: float | None,
    ) -> tuple[KnowledgeSearchHit, ...]: ...


class SearchKnowledgeTool:
    name = "search_knowledge"
    description = (
        "Searches an assigned knowledge base and returns citable document chunks"
    )
    input_schema = SearchKnowledgeInput
    output_schema = SearchKnowledgeOutput
    timeout_seconds = 15.0
    idempotent = True
    sensitive_fields: frozenset[str] = frozenset()

    def __init__(self, backend: KnowledgeSearchBackend) -> None:
        self._backend = backend

    async def execute(self, parameters: SearchKnowledgeInput) -> SearchKnowledgeOutput:
        try:
            results = await self._backend.search(
                knowledge_base_id=parameters.knowledge_base_id,
                query=parameters.query,
                metadata_filters=parameters.metadata_filters,
                top_k=parameters.top_k,
                score_threshold=parameters.score_threshold,
            )
        except KnowledgeIndexingError as error:
            raise ToolTransientError(
                "Knowledge search is temporarily unavailable"
            ) from error
        return SearchKnowledgeOutput(
            results=[
                SearchKnowledgeHit(
                    content=result.content,
                    score=result.score,
                    document_id=result.document_id,
                    chunk_id=result.chunk_id,
                    metadata=result.metadata,
                    citation=SearchKnowledgeCitation(
                        document_id=result.document_id,
                        chunk_id=result.chunk_id,
                    ),
                )
                for result in results
            ]
        )
