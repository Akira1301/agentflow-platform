import httpx

from agentflow.core.config import Settings
from agentflow.llm.exceptions import LLMConfigurationError
from agentflow.llm.mock import MockLLMProvider
from agentflow.llm.openai_compatible import OpenAICompatibleLLMProvider
from agentflow.llm.provider import LLMProvider


def create_llm_provider(
    settings: Settings, *, client: httpx.AsyncClient | None = None
) -> LLMProvider:
    if settings.llm_provider == "mock":
        return MockLLMProvider()
    if settings.llm_provider == "openai_compatible":
        if settings.llm_api_key is None or not settings.llm_api_key.get_secret_value():
            raise LLMConfigurationError(
                "AGENTFLOW_LLM_API_KEY is required for openai_compatible provider"
            )
        return OpenAICompatibleLLMProvider(
            base_url=str(settings.llm_base_url),
            api_key=settings.llm_api_key.get_secret_value(),
            default_model=settings.llm_default_model,
            timeout_seconds=settings.llm_timeout_seconds,
            max_retries=settings.llm_max_retries,
            retry_base_delay_seconds=settings.llm_retry_base_delay_seconds,
            retry_jitter_ratio=settings.llm_retry_jitter_ratio,
            client=client,
        )
    raise LLMConfigurationError(f"Unsupported LLM provider: {settings.llm_provider}")
