import asyncio
from collections import deque
from collections.abc import Iterable
from typing import TypeAlias, cast

from pydantic import BaseModel

from agentflow.llm.exceptions import (
    LLMResponseError,
    MockLLMResponseExhaustedError,
)
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    StructuredModel,
)

MockResponse: TypeAlias = (  # noqa: UP040
    CompletionResponse | StructuredCompletionResponse[BaseModel] | Exception
)
MockRequest: TypeAlias = (  # noqa: UP040
    CompletionRequest | StructuredCompletionRequest[BaseModel]
)


class MockLLMProvider:
    def __init__(
        self,
        responses: Iterable[MockResponse] = (),
        *,
        response_delay_seconds: float = 0,
    ) -> None:
        self._responses = deque(responses)
        self._response_delay_seconds = response_delay_seconds
        self.requests: list[MockRequest] = []

    def add_response(self, response: MockResponse) -> None:
        self._responses.append(response)

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        self.requests.append(request)
        response = await self._next_response()
        if not isinstance(response, CompletionResponse):
            raise LLMResponseError("Mock response is not a CompletionResponse")
        return response

    async def structured_completion(
        self, request: StructuredCompletionRequest[StructuredModel]
    ) -> StructuredCompletionResponse[StructuredModel]:
        self.requests.append(cast(StructuredCompletionRequest[BaseModel], request))
        response = await self._next_response()
        if not isinstance(response, StructuredCompletionResponse):
            raise LLMResponseError(
                "Mock response is not a StructuredCompletionResponse"
            )
        return cast(StructuredCompletionResponse[StructuredModel], response)

    async def close(self) -> None:
        return None

    async def _next_response(self) -> MockResponse:
        if self._response_delay_seconds:
            await asyncio.sleep(self._response_delay_seconds)
        if not self._responses:
            raise MockLLMResponseExhaustedError("No mock LLM responses remain")
        response = self._responses.popleft()
        if isinstance(response, Exception):
            raise response
        return response
