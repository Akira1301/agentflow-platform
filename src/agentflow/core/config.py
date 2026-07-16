from functools import lru_cache
from typing import Literal, Self

from pydantic import AnyHttpUrl, Field, PostgresDsn, SecretStr, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="AGENTFLOW_",
        case_sensitive=False,
        extra="ignore",
    )

    app_name: str = "AgentFlow Platform"
    app_env: str = "development"
    debug: bool = False
    log_level: str = "INFO"
    database_url: PostgresDsn
    llm_provider: Literal["mock", "openai_compatible"] = "mock"
    llm_base_url: AnyHttpUrl = AnyHttpUrl("https://api.openai.com/v1")
    llm_api_key: SecretStr | None = None
    llm_default_model: str = "gpt-4o-mini"
    llm_timeout_seconds: float = Field(default=30, gt=0)
    llm_max_retries: int = Field(default=2, ge=0, le=5)
    llm_retry_base_delay_seconds: float = Field(default=0.25, ge=0, le=10)
    tools_max_retries: int = Field(default=2, ge=0, le=5)
    tools_retry_base_delay_seconds: float = Field(default=0.1, ge=0, le=10)
    workflow_max_tool_calls: int = Field(default=3, ge=0, le=20)
    workflow_tool_result_max_chars: int = Field(default=4000, ge=128, le=50000)
    knowledge_chunk_size: int = Field(default=1000, ge=100, le=10000)
    knowledge_chunk_overlap: int = Field(default=200, ge=0, le=5000)
    knowledge_max_upload_bytes: int = Field(
        default=5 * 1024 * 1024, ge=1024, le=100 * 1024 * 1024
    )
    embedding_provider: Literal["mock", "openai_compatible"] = "mock"
    embedding_base_url: AnyHttpUrl = AnyHttpUrl("https://api.openai.com/v1")
    embedding_api_key: SecretStr | None = None
    embedding_dimensions: int = Field(default=32, ge=1, le=4096)
    embedding_timeout_seconds: float = Field(default=30, gt=0)
    embedding_max_retries: int = Field(default=2, ge=0, le=5)
    embedding_retry_base_delay_seconds: float = Field(default=0.25, ge=0, le=10)
    qdrant_url: AnyHttpUrl = AnyHttpUrl("http://localhost:6333")
    qdrant_api_key: SecretStr | None = None
    qdrant_timeout_seconds: float = Field(default=10, gt=0)

    @model_validator(mode="after")
    def validate_knowledge_chunking(self) -> Self:
        if self.knowledge_chunk_overlap >= self.knowledge_chunk_size:
            raise ValueError("knowledge_chunk_overlap must be less than chunk size")
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
