from dataclasses import dataclass
from typing import Protocol


@dataclass(frozen=True, slots=True)
class EmbeddingResult:
    vectors: tuple[tuple[float, ...], ...]
    model: str
    input_tokens: int


class EmbeddingProvider(Protocol):
    dimension: int

    async def embed(self, texts: tuple[str, ...], *, model: str) -> EmbeddingResult: ...

    async def close(self) -> None: ...
