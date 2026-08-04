import asyncio
import json
import re
from collections.abc import Awaitable, Callable
from time import perf_counter
from typing import Any

import httpx
from pydantic import ValidationError

from agentflow.core.reliability import RetryPolicy
from agentflow.llm.exceptions import (
    LLMAuthenticationError,
    LLMConnectionError,
    LLMProviderError,
    LLMRateLimitError,
    LLMRequestError,
    LLMResponseError,
    LLMStructuredOutputError,
    LLMTimeoutError,
)
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    StructuredModel,
    TokenUsage,
)
from agentflow.observability.metrics import RETRIES

TRANSIENT_STATUS_CODES = {408, 409, 429, 500, 502, 503, 504}


class OpenAICompatibleLLMProvider:
    def __init__(
        self,
        *,
        base_url: str,
        api_key: str,
        default_model: str,
        timeout_seconds: float,
        max_retries: int,
        retry_base_delay_seconds: float,
        retry_jitter_ratio: float = 0.2,
        client: httpx.AsyncClient | None = None,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        clock: Callable[[], float] = perf_counter,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._default_model = default_model
        self._timeout = timeout_seconds
        self._max_retries = max_retries
        self._retry_base_delay = retry_base_delay_seconds
        self._retry_policy = RetryPolicy(
            max_retries=max_retries,
            base_delay_seconds=retry_base_delay_seconds,
            max_delay_seconds=max(retry_base_delay_seconds, timeout_seconds),
            jitter_ratio=retry_jitter_ratio,
        )
        self._sleep = sleep
        self._clock = clock
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient()

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        payload = self._build_payload(request)
        return await self._execute(payload)

    async def structured_completion(
        self, request: StructuredCompletionRequest[StructuredModel]
    ) -> StructuredCompletionResponse[StructuredModel]:
        payload = self._build_payload(request.completion)
        schema_name = self._schema_name(request)
        payload["response_format"] = {
            "type": "json_schema",
            "json_schema": {
                "name": schema_name,
                "schema": request.response_model.model_json_schema(),
                "strict": request.strict,
            },
        }
        raw_response = await self._execute(payload)
        try:
            data = json.loads(raw_response.content)
            output = request.response_model.model_validate(data)
        except (json.JSONDecodeError, ValidationError) as exc:
            raise LLMStructuredOutputError(
                "LLM returned invalid structured output"
            ) from exc
        return StructuredCompletionResponse(output=output, raw_response=raw_response)

    async def close(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    def _build_payload(self, request: CompletionRequest) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "model": request.model or self._default_model,
            "messages": [
                {"role": message.role.value, "content": message.content}
                for message in request.messages
            ],
        }
        if request.temperature is not None:
            payload["temperature"] = request.temperature
        if request.max_tokens is not None:
            payload["max_tokens"] = request.max_tokens
        if request.stop is not None:
            payload["stop"] = list(request.stop)
        return payload

    async def _execute(self, payload: dict[str, Any]) -> CompletionResponse:
        started_at = self._clock()
        data = await self._request_with_retries(payload)
        duration_ms = max(0.0, (self._clock() - started_at) * 1000)
        return self._parse_response(data, duration_ms=duration_ms)

    async def _request_with_retries(self, payload: dict[str, Any]) -> dict[str, Any]:
        for attempt in range(self._max_retries + 1):
            try:
                return await self._send(payload)
            except LLMProviderError as exc:
                if not exc.retryable or attempt == self._max_retries:
                    raise
                RETRIES.labels(component="llm").inc()
                delay = self._retry_policy.delay(attempt + 1)
                await self._sleep(delay)
        raise AssertionError("Retry loop exited unexpectedly")

    async def _send(self, payload: dict[str, Any]) -> dict[str, Any]:
        try:
            response = await self._client.post(
                f"{self._base_url}/chat/completions",
                headers={
                    "Authorization": f"Bearer {self._api_key}",
                    "Content-Type": "application/json",
                },
                json=payload,
                timeout=self._timeout,
            )
        except httpx.TimeoutException as exc:
            raise LLMTimeoutError from exc
        except httpx.TransportError as exc:
            raise LLMConnectionError from exc

        if response.is_error:
            raise self._http_error(response)
        try:
            data = response.json()
        except ValueError as exc:
            raise LLMResponseError("LLM returned a non-JSON response") from exc
        if not isinstance(data, dict):
            raise LLMResponseError("LLM returned an invalid response object")
        return data

    def _http_error(self, response: httpx.Response) -> LLMProviderError:
        message = f"LLM request failed with status {response.status_code}"
        try:
            body = response.json()
            remote_message = body.get("error", {}).get("message")
            if isinstance(remote_message, str) and remote_message:
                message = f"{message}: {remote_message}"
        except (ValueError, AttributeError):
            pass
        message = message.replace(self._api_key, "[REDACTED]")

        if response.status_code in {401, 403}:
            return LLMAuthenticationError(message, status_code=response.status_code)
        if response.status_code == 429:
            return LLMRateLimitError(message)
        if response.status_code in TRANSIENT_STATUS_CODES:
            return LLMRequestError(
                message, retryable=True, status_code=response.status_code
            )
        return LLMRequestError(message, status_code=response.status_code)

    @staticmethod
    def _parse_response(
        data: dict[str, Any], *, duration_ms: float
    ) -> CompletionResponse:
        try:
            choice = data["choices"][0]
            content = choice["message"]["content"]
            usage_data = data["usage"]
            if not isinstance(content, str):
                raise TypeError
            usage = TokenUsage(
                prompt_tokens=int(usage_data["prompt_tokens"]),
                completion_tokens=int(usage_data["completion_tokens"]),
                total_tokens=int(usage_data["total_tokens"]),
            )
            return CompletionResponse(
                content=content,
                model=str(data["model"]),
                finish_reason=choice.get("finish_reason"),
                usage=usage,
                duration_ms=duration_ms,
                request_id=data.get("id"),
            )
        except (KeyError, IndexError, TypeError, ValueError) as exc:
            raise LLMResponseError(
                "LLM returned an invalid completion response"
            ) from exc

    @staticmethod
    def _schema_name(
        request: StructuredCompletionRequest[StructuredModel],
    ) -> str:
        source = request.schema_name or request.response_model.__name__
        normalized = re.sub(r"[^a-zA-Z0-9_-]", "_", source)[:64]
        return normalized or "structured_output"
