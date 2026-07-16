import asyncio

import httpx
from pydantic import BaseModel, ConfigDict, Field, ValidationError

from agentflow.knowledge.domain.errors import KnowledgeIndexingError
from agentflow.knowledge.embeddings.provider import EmbeddingResult


class _EmbeddingItem(BaseModel):
    model_config = ConfigDict(extra="ignore")

    index: int
    embedding: list[float]


class _Usage(BaseModel):
    prompt_tokens: int = 0


class _EmbeddingResponse(BaseModel):
    data: list[_EmbeddingItem]
    model: str
    usage: _Usage = Field(default_factory=_Usage)


class OpenAICompatibleEmbeddingProvider:
    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        dimension: int,
        timeout_seconds: float,
        max_retries: int,
        retry_base_delay_seconds: float,
        transport: httpx.AsyncBaseTransport | None = None,
    ) -> None:
        self.dimension = dimension
        self._max_retries = max_retries
        self._retry_base_delay_seconds = retry_base_delay_seconds
        self._client = httpx.AsyncClient(
            base_url=base_url.rstrip("/") + "/",
            headers={"Authorization": f"Bearer {api_key}"},
            timeout=timeout_seconds,
            transport=transport,
        )

    async def embed(self, texts: tuple[str, ...], *, model: str) -> EmbeddingResult:
        if not texts:
            return EmbeddingResult(vectors=(), model=model, input_tokens=0)
        payload = {
            "input": list(texts),
            "model": model,
            "encoding_format": "float",
            "dimensions": self.dimension,
        }
        for attempt in range(self._max_retries + 1):
            try:
                response = await self._client.post("embeddings", json=payload)
                if (
                    response.status_code in {408, 409, 429}
                    or response.status_code >= 500
                ):
                    raise httpx.HTTPStatusError(
                        "Temporary embeddings API error",
                        request=response.request,
                        response=response,
                    )
                response.raise_for_status()
                parsed = _EmbeddingResponse.model_validate(response.json())
                ordered = sorted(parsed.data, key=lambda item: item.index)
                vectors = tuple(tuple(item.embedding) for item in ordered)
                if len(vectors) != len(texts) or any(
                    len(vector) != self.dimension for vector in vectors
                ):
                    raise KnowledgeIndexingError(
                        "Embeddings API returned an unexpected vector shape"
                    )
                return EmbeddingResult(
                    vectors=vectors,
                    model=parsed.model,
                    input_tokens=parsed.usage.prompt_tokens,
                )
            except (
                httpx.TimeoutException,
                httpx.TransportError,
                httpx.HTTPStatusError,
            ) as error:
                if attempt >= self._max_retries or (
                    isinstance(error, httpx.HTTPStatusError)
                    and error.response.status_code not in {408, 409, 429}
                    and error.response.status_code < 500
                ):
                    raise KnowledgeIndexingError("Embeddings request failed") from error
                await asyncio.sleep(self._retry_base_delay_seconds * (2**attempt))
            except (ValidationError, ValueError) as error:
                raise KnowledgeIndexingError("Invalid embeddings response") from error
        raise AssertionError("Embedding retry loop did not return")

    async def close(self) -> None:
        await self._client.aclose()
