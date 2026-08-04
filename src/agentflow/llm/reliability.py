from agentflow.core.reliability import (
    AsyncCircuitBreaker,
    CircuitOpenError,
    FailureClass,
    classify_failure,
)
from agentflow.llm.exceptions import LLMCircuitOpenError
from agentflow.llm.models import (
    CompletionRequest,
    CompletionResponse,
    StructuredCompletionRequest,
    StructuredCompletionResponse,
    StructuredModel,
)
from agentflow.llm.provider import LLMProvider


class CircuitBreakingLLMProvider:
    def __init__(
        self,
        provider: LLMProvider,
        *,
        failure_threshold: int,
        reset_timeout_seconds: float,
    ) -> None:
        self._provider = provider
        self._breaker = AsyncCircuitBreaker(
            failure_threshold=failure_threshold,
            reset_timeout_seconds=reset_timeout_seconds,
        )

    async def complete(self, request: CompletionRequest) -> CompletionResponse:
        return await self._call(lambda: self._provider.complete(request))

    async def structured_completion(
        self, request: StructuredCompletionRequest[StructuredModel]
    ) -> StructuredCompletionResponse[StructuredModel]:
        return await self._call(lambda: self._provider.structured_completion(request))

    async def close(self) -> None:
        await self._provider.close()

    async def _call(self, operation):
        try:
            await self._breaker.before_call()
        except CircuitOpenError as error:
            raise LLMCircuitOpenError from error
        try:
            result = await operation()
        except Exception as error:
            await self._breaker.record_failure(
                retryable=classify_failure(error) is FailureClass.RETRYABLE
            )
            raise
        await self._breaker.record_success()
        return result
