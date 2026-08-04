from collections.abc import Awaitable, Callable

import httpx
import pytest
from pydantic import BaseModel

from agentflow.llm.exceptions import (
    LLMAuthenticationError,
    LLMRequestError,
    LLMStructuredOutputError,
    LLMTimeoutError,
)
from agentflow.llm.models import (
    CompletionRequest,
    LLMMessage,
    MessageRole,
    StructuredCompletionRequest,
)
from agentflow.llm.openai_compatible import OpenAICompatibleLLMProvider

Handler = Callable[[httpx.Request], httpx.Response]


class Answer(BaseModel):
    answer: str
    confidence: float


def completion_request() -> CompletionRequest:
    return CompletionRequest(
        messages=(LLMMessage(role=MessageRole.USER, content="Hello"),),
        temperature=0.2,
        max_tokens=100,
        stop=("END",),
    )


def completion_payload(content: str = "Hello") -> dict:
    return {
        "id": "chatcmpl-test",
        "model": "test-model",
        "choices": [
            {
                "message": {"role": "assistant", "content": content},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": 4,
            "completion_tokens": 2,
            "total_tokens": 6,
        },
    }


def provider(
    client: httpx.AsyncClient,
    *,
    max_retries: int = 2,
    sleep: Callable[[float], Awaitable[None]] | None = None,
    clock: Callable[[], float] | None = None,
) -> OpenAICompatibleLLMProvider:
    async def no_sleep(_: float) -> None:
        return None

    return OpenAICompatibleLLMProvider(
        base_url="https://llm.example/v1/",
        api_key="sk-secret",
        default_model="default-model",
        timeout_seconds=5,
        max_retries=max_retries,
        retry_base_delay_seconds=0.1,
        retry_jitter_ratio=0,
        client=client,
        sleep=sleep or no_sleep,
        clock=clock or (lambda: 1.0),
    )


async def test_completion_maps_request_response_usage_and_duration() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url == "https://llm.example/v1/chat/completions"
        assert request.headers["Authorization"] == "Bearer sk-secret"
        body = __import__("json").loads(request.content)
        assert body == {
            "model": "default-model",
            "messages": [{"role": "user", "content": "Hello"}],
            "temperature": 0.2,
            "max_tokens": 100,
            "stop": ["END"],
        }
        return httpx.Response(200, json=completion_payload())

    clock_values = iter([10.0, 10.25])
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        response = await provider(client, clock=lambda: next(clock_values)).complete(
            completion_request()
        )

    assert response.content == "Hello"
    assert response.request_id == "chatcmpl-test"
    assert response.usage.prompt_tokens == 4
    assert response.usage.completion_tokens == 2
    assert response.usage.total_tokens == 6
    assert response.duration_ms == 250


async def test_structured_completion_sends_schema_and_validates_output() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = __import__("json").loads(request.content)
        response_format = body["response_format"]
        assert response_format["type"] == "json_schema"
        assert response_format["json_schema"]["name"] == "answer_schema"
        assert response_format["json_schema"]["strict"] is True
        assert "properties" in response_format["json_schema"]["schema"]
        return httpx.Response(
            200,
            json=completion_payload('{"answer":"yes","confidence":0.9}'),
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        response = await provider(client).structured_completion(
            StructuredCompletionRequest(
                completion=completion_request(),
                response_model=Answer,
                schema_name="answer schema",
            )
        )

    assert response.output == Answer(answer="yes", confidence=0.9)


async def test_invalid_structured_output_raises_unified_error() -> None:
    transport = httpx.MockTransport(
        lambda _: httpx.Response(200, json=completion_payload('{"answer": 1}'))
    )
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(LLMStructuredOutputError):
            await provider(client).structured_completion(
                StructuredCompletionRequest(
                    completion=completion_request(), response_model=Answer
                )
            )


async def test_retries_only_transient_http_errors_with_backoff() -> None:
    calls = 0
    delays: list[float] = []

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls < 3:
            return httpx.Response(503, json={"error": {"message": "temporary"}})
        return httpx.Response(200, json=completion_payload())

    async def record_sleep(delay: float) -> None:
        delays.append(delay)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        response = await provider(client, sleep=record_sleep).complete(
            completion_request()
        )

    assert response.content == "Hello"
    assert calls == 3
    assert delays == [0.1, 0.2]


async def test_does_not_retry_permanent_error() -> None:
    calls = 0

    def handler(_: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(400, json={"error": {"message": "bad request"}})

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(LLMRequestError) as error:
            await provider(client).complete(completion_request())

    assert not error.value.retryable
    assert calls == 1


async def test_timeout_is_retried_only_up_to_limit() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ReadTimeout("slow", request=request)

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        with pytest.raises(LLMTimeoutError):
            await provider(client, max_retries=1).complete(completion_request())

    assert calls == 2


async def test_api_key_is_redacted_from_provider_error() -> None:
    transport = httpx.MockTransport(
        lambda _: httpx.Response(401, json={"error": {"message": "invalid sk-secret"}})
    )
    async with httpx.AsyncClient(transport=transport) as client:
        with pytest.raises(LLMAuthenticationError) as error:
            await provider(client).complete(completion_request())

    assert "sk-secret" not in str(error.value)
    assert "[REDACTED]" in str(error.value)
