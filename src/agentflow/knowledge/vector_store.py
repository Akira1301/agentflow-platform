from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True, slots=True)
class VectorRecord:
    id: str
    vector: tuple[float, ...]
    payload: dict[str, Any]


@dataclass(frozen=True, slots=True)
class VectorSearchResult:
    id: str
    score: float
    payload: dict[str, Any]


class VectorStore(Protocol):
    async def ensure_collection(self, name: str, *, dimension: int) -> None: ...

    async def delete_collection(self, name: str) -> None: ...

    async def upsert(self, name: str, records: tuple[VectorRecord, ...]) -> None: ...

    async def delete_document(self, name: str, document_id: str) -> None: ...

    async def search(
        self,
        name: str,
        vector: tuple[float, ...],
        *,
        metadata_filters: dict[str, Any],
        top_k: int,
        score_threshold: float | None,
    ) -> tuple[VectorSearchResult, ...]: ...

    async def close(self) -> None: ...


def knowledge_collection_name(knowledge_base_id: str) -> str:
    return f"knowledge_{knowledge_base_id.replace('-', '')}"
