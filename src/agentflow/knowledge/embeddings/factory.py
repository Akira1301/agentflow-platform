from agentflow.core.config import Settings
from agentflow.knowledge.embeddings.mock import MockEmbeddingProvider
from agentflow.knowledge.embeddings.openai_compatible import (
    OpenAICompatibleEmbeddingProvider,
)
from agentflow.knowledge.embeddings.provider import EmbeddingProvider


def create_embedding_provider(settings: Settings) -> EmbeddingProvider:
    if settings.embedding_provider == "mock":
        return MockEmbeddingProvider(dimension=settings.embedding_dimensions)
    if settings.embedding_api_key is None:
        raise ValueError("AGENTFLOW_EMBEDDING_API_KEY is required")
    return OpenAICompatibleEmbeddingProvider(
        base_url=str(settings.embedding_base_url),
        api_key=settings.embedding_api_key.get_secret_value(),
        dimension=settings.embedding_dimensions,
        timeout_seconds=settings.embedding_timeout_seconds,
        max_retries=settings.embedding_max_retries,
        retry_base_delay_seconds=settings.embedding_retry_base_delay_seconds,
    )
