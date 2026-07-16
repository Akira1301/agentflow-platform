import httpx
import pytest

from agentflow.core.config import Settings
from agentflow.llm.exceptions import LLMConfigurationError
from agentflow.llm.factory import create_llm_provider
from agentflow.llm.mock import MockLLMProvider
from agentflow.llm.openai_compatible import OpenAICompatibleLLMProvider


def settings(**overrides: object) -> Settings:
    values = {
        "database_url": "postgresql+asyncpg://agentflow:agentflow@localhost/agentflow",
        **overrides,
    }
    return Settings(**values)  # type: ignore[arg-type]


def test_factory_selects_mock_provider() -> None:
    provider = create_llm_provider(settings(llm_provider="mock"))

    assert isinstance(provider, MockLLMProvider)


async def test_factory_builds_openai_compatible_provider() -> None:
    async with httpx.AsyncClient() as client:
        provider = create_llm_provider(
            settings(llm_provider="openai_compatible", llm_api_key="sk-secret"),
            client=client,
        )

        assert isinstance(provider, OpenAICompatibleLLMProvider)


def test_factory_requires_api_key() -> None:
    with pytest.raises(LLMConfigurationError):
        create_llm_provider(settings(llm_provider="openai_compatible"))


def test_settings_repr_does_not_expose_api_key() -> None:
    configured = settings(llm_api_key="sk-secret")

    assert "sk-secret" not in repr(configured)
