from functools import lru_cache
from typing import Literal, Self

from pydantic import (
    AnyHttpUrl,
    BaseModel,
    Field,
    PostgresDsn,
    RedisDsn,
    SecretStr,
    model_validator,
)
from pydantic_settings import BaseSettings, SettingsConfigDict


class ReadonlySQLConnectionSettings(BaseModel):
    database_url: SecretStr
    allowed_schemas: frozenset[str] = frozenset()
    allowed_tables: frozenset[str] = frozenset()
    allowed_functions: frozenset[str] = frozenset()
    sensitive_columns: frozenset[str] = frozenset()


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
    llm_retry_jitter_ratio: float = Field(default=0.2, ge=0, le=1)
    tools_max_retries: int = Field(default=2, ge=0, le=5)
    tools_retry_base_delay_seconds: float = Field(default=0.1, ge=0, le=10)
    tools_retry_jitter_ratio: float = Field(default=0.2, ge=0, le=1)
    readonly_sql_connections: dict[str, ReadonlySQLConnectionSettings] = Field(
        default_factory=dict
    )
    readonly_sql_statement_timeout_seconds: float = Field(default=5, gt=0, le=60)
    readonly_sql_max_rows: int = Field(default=200, ge=1, le=10000)
    readonly_sql_max_result_bytes: int = Field(
        default=262144, ge=1024, le=10 * 1024 * 1024
    )
    workflow_max_tool_calls: int = Field(default=3, ge=0, le=20)
    workflow_tool_result_max_chars: int = Field(default=4000, ge=128, le=50000)
    workflow_node_timeout_seconds: float = Field(default=30, gt=0, le=600)
    workflow_node_max_retries: int = Field(default=1, ge=0, le=5)
    workflow_node_retry_base_delay_seconds: float = Field(default=0.25, ge=0)
    workflow_node_retry_max_delay_seconds: float = Field(default=5, ge=0)
    workflow_node_retry_jitter_ratio: float = Field(default=0.2, ge=0, le=1)
    workflow_token_budget: int = Field(default=20000, ge=1, le=10_000_000)
    circuit_breaker_failure_threshold: int = Field(default=5, ge=1, le=100)
    circuit_breaker_reset_timeout_seconds: float = Field(default=30, gt=0)
    stuck_run_threshold_seconds: float = Field(default=120, gt=0)
    stuck_run_scan_interval_seconds: float = Field(default=30, gt=0)
    stuck_run_batch_size: int = Field(default=100, ge=1, le=1000)
    worker_shutdown_grace_seconds: float = Field(default=30, gt=0, le=3600)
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
    kafka_bootstrap_servers: str = "localhost:9092"
    kafka_client_id: str = "agentflow-api"
    kafka_consumer_group: str = "agentflow-worker"
    kafka_run_requested_topic: str = "agent.run.requested"
    kafka_run_events_topic: str = "agent.run.events"
    kafka_dead_letter_topic: str = "agent.run.requested.dlq"
    kafka_analytics_topic: str = "agent.analytics.events"
    kafka_analytics_consumer_group: str = "agentflow-analytics"
    kafka_request_timeout_seconds: float = Field(default=30, gt=0)
    kafka_max_poll_interval_seconds: int = Field(default=3700, ge=60)
    outbox_batch_size: int = Field(default=100, ge=1, le=1000)
    outbox_poll_interval_seconds: float = Field(default=1, gt=0)
    outbox_retry_base_delay_seconds: float = Field(default=1, ge=0)
    outbox_retry_max_delay_seconds: float = Field(default=300, ge=0)
    outbox_lock_timeout_seconds: float = Field(default=300, gt=0)
    redis_url: RedisDsn = RedisDsn("redis://localhost:6379/0")
    redis_key_prefix: str = Field(default="agentflow", min_length=1)
    redis_socket_timeout_seconds: float = Field(default=1, gt=0)
    redis_run_lock_ttl_seconds: float = Field(default=30, gt=0)
    redis_lock_heartbeat_seconds: float = Field(default=10, gt=0)
    redis_idempotency_ttl_seconds: int = Field(default=604800, ge=60)
    redis_cancellation_ttl_seconds: int = Field(default=86400, ge=60)
    clickhouse_url: AnyHttpUrl = AnyHttpUrl("http://localhost:8123")
    clickhouse_database: str = Field(default="agentflow_analytics", min_length=1)
    clickhouse_username: str = "default"
    clickhouse_password: SecretStr = SecretStr("")
    clickhouse_timeout_seconds: float = Field(default=10, gt=0)
    analytics_batch_size: int = Field(default=100, ge=1, le=5000)
    analytics_batch_wait_seconds: float = Field(default=1, gt=0)
    analytics_max_retries: int = Field(default=3, ge=0, le=10)
    analytics_retry_base_delay_seconds: float = Field(default=0.5, ge=0)
    analytics_input_cost_per_million_tokens: float = Field(default=0, ge=0)
    analytics_output_cost_per_million_tokens: float = Field(default=0, ge=0)
    otel_enabled: bool = False
    otel_exporter_otlp_endpoint: AnyHttpUrl | None = None
    metrics_port: int = Field(default=9001, ge=1024, le=65535)
    api_access_token: SecretStr = SecretStr("development-api-token")
    sse_access_token: SecretStr = SecretStr("development-sse-token")
    sse_max_connections: int = Field(default=100, ge=1, le=10000)
    sse_heartbeat_seconds: float = Field(default=15, gt=0, le=300)
    sse_poll_interval_seconds: float = Field(default=0.5, gt=0, le=10)
    sse_batch_size: int = Field(default=100, ge=1, le=1000)

    @model_validator(mode="after")
    def validate_knowledge_chunking(self) -> Self:
        if self.knowledge_chunk_overlap >= self.knowledge_chunk_size:
            raise ValueError("knowledge_chunk_overlap must be less than chunk size")
        if self.outbox_retry_max_delay_seconds < self.outbox_retry_base_delay_seconds:
            raise ValueError("outbox retry max delay must be at least the base delay")
        if self.redis_lock_heartbeat_seconds >= self.redis_run_lock_ttl_seconds:
            raise ValueError("Redis lock heartbeat must be shorter than lock TTL")
        if self.outbox_lock_timeout_seconds <= self.kafka_request_timeout_seconds:
            raise ValueError(
                "Outbox lock timeout must be longer than the Kafka request timeout"
            )
        if (
            self.workflow_node_retry_max_delay_seconds
            < self.workflow_node_retry_base_delay_seconds
        ):
            raise ValueError("Workflow retry max delay must be at least the base delay")
        if self.stuck_run_threshold_seconds <= self.workflow_node_timeout_seconds:
            raise ValueError("Stuck Run threshold must exceed the node timeout")
        if self.app_env.casefold() in {"production", "prod"}:
            insecure_tokens = {
                "development-api-token",
                "development-sse-token",
                "",
            }
            if (
                self.api_access_token.get_secret_value() in insecure_tokens
                or self.sse_access_token.get_secret_value() in insecure_tokens
            ):
                raise ValueError(
                    "Production requires explicit non-development API and SSE tokens"
                )
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()  # type: ignore[call-arg]
