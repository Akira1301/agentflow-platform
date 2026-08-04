class LLMProviderError(Exception):
    def __init__(
        self,
        message: str,
        *,
        retryable: bool = False,
        status_code: int | None = None,
    ) -> None:
        super().__init__(message)
        self.retryable = retryable
        self.status_code = status_code


class LLMConfigurationError(LLMProviderError):
    pass


class LLMRequestError(LLMProviderError):
    pass


class LLMAuthenticationError(LLMRequestError):
    pass


class LLMRateLimitError(LLMRequestError):
    def __init__(self, message: str, *, status_code: int = 429) -> None:
        super().__init__(message, retryable=True, status_code=status_code)


class LLMTimeoutError(LLMProviderError):
    def __init__(self, message: str = "LLM request timed out") -> None:
        super().__init__(message, retryable=True)


class LLMConnectionError(LLMProviderError):
    def __init__(self, message: str = "LLM provider is unavailable") -> None:
        super().__init__(message, retryable=True)


class LLMResponseError(LLMProviderError):
    pass


class LLMStructuredOutputError(LLMResponseError):
    pass


class MockLLMResponseExhaustedError(LLMProviderError):
    pass


class LLMCircuitOpenError(LLMProviderError):
    def __init__(self) -> None:
        super().__init__("LLM circuit breaker is open", retryable=True)
