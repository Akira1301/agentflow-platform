import json

import httpx
import pytest

from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.knowledge.embeddings.mock import MockEmbeddingProvider
from agentflow.knowledge.embeddings.openai_compatible import (
    OpenAICompatibleEmbeddingProvider,
)


async def test_mock_embeddings_are_deterministic_and_semantic() -> None:
    provider = MockEmbeddingProvider(dimension=16)

    result = await provider.embed(
        ("alpha beta", "alpha beta", "gamma"), model="mock-embedding"
    )

    assert result.vectors[0] == result.vectors[1]
    assert result.vectors[0] != result.vectors[2]
    assert all(len(vector) == 16 for vector in result.vectors)


async def test_openai_compatible_embedding_provider_batches_inputs() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["input"] == ["first", "second"]
        assert body["dimensions"] == 3
        assert request.headers["Authorization"] == "Bearer secret"
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 1, "embedding": [0.0, 1.0, 0.0]},
                    {"index": 0, "embedding": [1.0, 0.0, 0.0]},
                ],
                "model": "embedding-model",
                "usage": {"prompt_tokens": 4},
            },
        )

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://example.test/v1",
        api_key="secret",
        dimension=3,
        timeout_seconds=1,
        max_retries=0,
        retry_base_delay_seconds=0,
        transport=httpx.MockTransport(handler),
    )

    result = await provider.embed(("first", "second"), model="embedding-model")

    assert result.vectors == ((1.0, 0.0, 0.0), (0.0, 1.0, 0.0))
    assert result.input_tokens == 4
    await provider.close()


async def test_openai_provider_rejects_wrong_vector_shape() -> None:
    async def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "data": [{"index": 0, "embedding": [1.0]}],
                "model": "embedding-model",
            },
        )

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://example.test/v1",
        api_key="secret",
        dimension=3,
        timeout_seconds=1,
        max_retries=0,
        retry_base_delay_seconds=0,
        transport=httpx.MockTransport(handler),
    )
    with pytest.raises(KnowledgeIndexingError):
        await provider.embed(("text",), model="embedding-model")
    await provider.close()


async def test_openai_provider_retries_a_temporary_error() -> None:
    attempts = 0

    async def handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(500, json={"error": "temporary"})
        return httpx.Response(
            200,
            json={
                "data": [{"index": 0, "embedding": [1.0, 0.0]}],
                "model": "embedding-model",
            },
        )

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://example.test/v1",
        api_key="secret",
        dimension=2,
        timeout_seconds=1,
        max_retries=1,
        retry_base_delay_seconds=0,
        transport=httpx.MockTransport(handler),
    )

    result = await provider.embed(("text",), model="embedding-model")

    assert result.vectors == ((1.0, 0.0),)
    assert attempts == 2
    await provider.close()


async def test_openai_provider_does_not_retry_a_permanent_error() -> None:
    attempts = 0

    async def handler(_: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(400, json={"error": "invalid input"})

    provider = OpenAICompatibleEmbeddingProvider(
        base_url="https://example.test/v1",
        api_key="secret",
        dimension=2,
        timeout_seconds=1,
        max_retries=3,
        retry_base_delay_seconds=0,
        transport=httpx.MockTransport(handler),
    )

    with pytest.raises(KnowledgeIndexingError):
        await provider.embed(("text",), model="embedding-model")

    assert attempts == 1
    await provider.close()
