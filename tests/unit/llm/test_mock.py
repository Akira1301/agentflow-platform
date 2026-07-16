import pytest
from pydantic import BaseModel

from agentflow.llm.exceptions import (
    LLMTimeoutError,
    MockLLMResponseExhaustedError,
)
from agentflow.llm.mock import MockLLMProvider
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    LLMMessage,
    MessageRole,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    TokenUsage,
)


class Answer(BaseModel):
    answer: str


def completion_response(content: str) -> CompletionResponse:
    return CompletionResponse(
        content=content,
        model="test-model",
        finish_reason="stop",
        usage=TokenUsage(prompt_tokens=2, completion_tokens=1, total_tokens=3),
        duration_ms=1.5,
    )


def request() -> CompletionRequest:
    return CompletionRequest(
        messages=(LLMMessage(role=MessageRole.USER, content="Hello"),)
    )


async def test_mock_returns_preconfigured_sequence_and_records_requests() -> None:
    provider = MockLLMProvider(
        [completion_response("first"), completion_response("second")]
    )

    first = await provider.complete(request())
    second = await provider.complete(request())

    assert first.content == "first"
    assert second.content == "second"
    assert len(provider.requests) == 2

    with pytest.raises(MockLLMResponseExhaustedError):
        await provider.complete(request())


async def test_mock_can_raise_preconfigured_exception() -> None:
    provider = MockLLMProvider([LLMTimeoutError()])

    with pytest.raises(LLMTimeoutError):
        await provider.complete(request())


async def test_mock_supports_structured_responses() -> None:
    structured = StructuredCompletionResponse(
        output=Answer(answer="yes"),
        raw_response=completion_response('{"answer":"yes"}'),
    )
    provider = MockLLMProvider([structured])

    response = await provider.structured_completion(
        StructuredCompletionRequest(completion=request(), response_model=Answer)
    )

    assert response.output.answer == "yes"
