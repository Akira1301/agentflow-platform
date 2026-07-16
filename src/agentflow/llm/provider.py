from typing import Protocol

from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    StructuredModel,
)


class LLMProvider(Protocol):
    async def complete(self, request: CompletionRequest) -> CompletionResponse: ...

    async def structured_completion(
        self, request: StructuredCompletionRequest[StructuredModel]
    ) -> StructuredCompletionResponse[StructuredModel]: ...

    async def close(self) -> None: ...
