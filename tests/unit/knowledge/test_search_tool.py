from uuid import uuid4

import pytest

from agentflow.knowledge.application.search import KnowledgeSearchHit
from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.knowledge.tool import SearchKnowledgeInput, SearchKnowledgeTool
from agentflow.tools.exceptions import ToolTransientError


class SearchBackendStub:
    def __init__(self, hit: KnowledgeSearchHit) -> None:
        self.hit = hit
        self.parameters = None

    async def search(self, **parameters):
        self.parameters = parameters
        return (self.hit,)


async def test_search_knowledge_returns_citable_ids_and_forwards_limits() -> None:
    document_id = uuid4()
    chunk_id = uuid4()
    backend = SearchBackendStub(
        KnowledgeSearchHit(
            content="Relevant knowledge",
            score=0.91,
            document_id=document_id,
            chunk_id=chunk_id,
            metadata={"team": "platform"},
        )
    )
    tool = SearchKnowledgeTool(backend)

    output = await tool.execute(
        SearchKnowledgeInput(
            knowledge_base_id=uuid4(),
            query="deployment",
            metadata_filters={"team": "platform"},
            top_k=3,
            score_threshold=0.7,
        )
    )

    assert output.results[0].document_id == document_id
    assert output.results[0].chunk_id == chunk_id
    assert output.results[0].citation.document_id == document_id
    assert backend.parameters["top_k"] == 3
    assert backend.parameters["score_threshold"] == 0.7


async def test_search_knowledge_classifies_qdrant_failure_as_transient() -> None:
    class FailingBackend:
        async def search(self, **parameters):
            raise KnowledgeIndexingError("Qdrant unavailable")

    tool = SearchKnowledgeTool(FailingBackend())

    with pytest.raises(ToolTransientError) as captured:
        await tool.execute(
            SearchKnowledgeInput(knowledge_base_id=uuid4(), query="deployment")
        )

    assert "Qdrant unavailable" not in str(captured.value)
