import hashlib
import math
import re

from agentflow.knowledge.embeddings.provider import EmbeddingResult


class MockEmbeddingProvider:
    def __init__(self, *, dimension: int = 32) -> None:
        if dimension < 1:
            raise ValueError("Embedding dimension must be positive")
        self.dimension = dimension
        self.requests: list[tuple[tuple[str, ...], str]] = []

    async def embed(self, texts: tuple[str, ...], *, model: str) -> EmbeddingResult:
        self.requests.append((texts, model))
        vectors = tuple(self._embed_text(text) for text in texts)
        return EmbeddingResult(
            vectors=vectors,
            model=model,
            input_tokens=sum(len(re.findall(r"\S+", text)) for text in texts),
        )

    async def close(self) -> None:
        return None

    def _embed_text(self, text: str) -> tuple[float, ...]:
        values = [0.0] * self.dimension
        for token in re.findall(r"\w+", text.casefold()):
            digest = hashlib.sha256(token.encode()).digest()
            index = int.from_bytes(digest[:4], "big") % self.dimension
            values[index] += 1.0
        norm = math.sqrt(sum(value * value for value in values))
        if norm == 0:
            return tuple(values)
        return tuple(value / norm for value in values)
