from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from agentflow.analytics.client import ClickHouseAnalyticsStore
from agentflow.analytics.llm import InstrumentedLLMProvider
from agentflow.api.errors import register_exception_handlers
from agentflow.api.router import api_router
from agentflow.coordination.redis import RedisRunCoordinationStore
from agentflow.core.config import Settings, get_settings
from agentflow.core.logging import configure_logging
from agentflow.core.middleware import CorrelationIdMiddleware
from agentflow.infrastructure.database.connection import Database
from agentflow.knowledge.application.search import KnowledgeSearchService
from agentflow.knowledge.embeddings.factory import create_embedding_provider
from agentflow.knowledge.infrastructure.lookup import SqlAlchemyKnowledgeBaseLoader
from agentflow.knowledge.infrastructure.qdrant import QdrantVectorStore
from agentflow.knowledge.tool import SearchKnowledgeTool
from agentflow.llm.factory import create_llm_provider
from agentflow.observability.tracing import configure_tracing
from agentflow.runs.infrastructure.event_repository import (
    SqlAlchemyRunStreamEventStore,
)
from agentflow.runs.streaming import RunEventStreamService, SSEConnectionLimiter
from agentflow.services.readiness import DatabaseReadinessService
from agentflow.tools import ToolRegistry, register_builtin_tools
from agentflow.tools.readonly_sql import build_execute_readonly_sql_tool
from agentflow.tools.sqlalchemy import SqlAlchemyToolCallRecorder
from agentflow.workflows.service import WorkflowExecutionService
from agentflow.workflows.sqlalchemy import SqlAlchemyWorkflowPersistence


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_tracing(
        service_name="agentflow-api",
        enabled=settings.otel_enabled,
        endpoint=(
            None
            if settings.otel_exporter_otlp_endpoint is None
            else str(settings.otel_exporter_otlp_endpoint)
        ),
    )
    configure_logging(settings.log_level)
    database = Database(str(settings.database_url))
    coordination = RedisRunCoordinationStore(
        str(settings.redis_url),
        key_prefix=settings.redis_key_prefix,
        socket_timeout_seconds=settings.redis_socket_timeout_seconds,
    )
    analytics_store = ClickHouseAnalyticsStore(
        url=str(settings.clickhouse_url),
        database=settings.clickhouse_database,
        username=settings.clickhouse_username,
        password=settings.clickhouse_password.get_secret_value(),
        timeout_seconds=settings.clickhouse_timeout_seconds,
    )
    llm_provider = InstrumentedLLMProvider(
        create_llm_provider(settings),
        provider_name=settings.llm_provider,
        default_model=settings.llm_default_model,
        input_cost_per_million_tokens=settings.analytics_input_cost_per_million_tokens,
        output_cost_per_million_tokens=settings.analytics_output_cost_per_million_tokens,
    )
    embedding_provider = create_embedding_provider(settings)
    vector_store = QdrantVectorStore(
        url=str(settings.qdrant_url),
        api_key=(
            None
            if settings.qdrant_api_key is None
            else settings.qdrant_api_key.get_secret_value()
        ),
        timeout_seconds=settings.qdrant_timeout_seconds,
    )
    tool_registry = ToolRegistry(
        recorder=SqlAlchemyToolCallRecorder(database.session_factory),
        max_retries=settings.tools_max_retries,
        retry_base_delay_seconds=settings.tools_retry_base_delay_seconds,
        retry_jitter_ratio=settings.tools_retry_jitter_ratio,
        circuit_breaker_failure_threshold=settings.circuit_breaker_failure_threshold,
        circuit_breaker_reset_timeout_seconds=(
            settings.circuit_breaker_reset_timeout_seconds
        ),
    )
    readonly_sql_tool = build_execute_readonly_sql_tool(settings)
    register_builtin_tools(tool_registry, readonly_sql_tool=readonly_sql_tool)
    knowledge_search_service = KnowledgeSearchService(
        knowledge_bases=SqlAlchemyKnowledgeBaseLoader(database.session_factory),
        embedding_provider=embedding_provider,
        vector_store=vector_store,
    )
    tool_registry.register(SearchKnowledgeTool(knowledge_search_service))
    workflow_service = WorkflowExecutionService(
        llm_provider=llm_provider,
        persistence=SqlAlchemyWorkflowPersistence(database.session_factory),
        tool_registry=tool_registry,
        max_tool_calls=settings.workflow_max_tool_calls,
        tool_result_max_chars=settings.workflow_tool_result_max_chars,
        node_timeout_seconds=settings.workflow_node_timeout_seconds,
        node_max_retries=settings.workflow_node_max_retries,
        node_retry_base_delay_seconds=(settings.workflow_node_retry_base_delay_seconds),
        node_retry_max_delay_seconds=settings.workflow_node_retry_max_delay_seconds,
        node_retry_jitter_ratio=settings.workflow_node_retry_jitter_ratio,
        token_budget=settings.workflow_token_budget,
        circuit_breaker_failure_threshold=settings.circuit_breaker_failure_threshold,
        circuit_breaker_reset_timeout_seconds=(
            settings.circuit_breaker_reset_timeout_seconds
        ),
    )
    run_event_stream_service = RunEventStreamService(
        store=SqlAlchemyRunStreamEventStore(database.session_factory),
        limiter=SSEConnectionLimiter(settings.sse_max_connections),
        heartbeat_seconds=settings.sse_heartbeat_seconds,
        poll_interval_seconds=settings.sse_poll_interval_seconds,
        batch_size=settings.sse_batch_size,
    )

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            try:
                await llm_provider.close()
            finally:
                try:
                    await embedding_provider.close()
                finally:
                    try:
                        await vector_store.close()
                    finally:
                        try:
                            await coordination.close()
                        finally:
                            try:
                                await readonly_sql_tool.close()
                            finally:
                                try:
                                    await analytics_store.close()
                                finally:
                                    await database.close()

    app = FastAPI(
        title=settings.app_name,
        debug=settings.debug,
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.database = database
    app.state.coordination = coordination
    app.state.analytics_store = analytics_store
    app.state.llm_provider = llm_provider
    app.state.embedding_provider = embedding_provider
    app.state.vector_store = vector_store
    app.state.knowledge_search_service = knowledge_search_service
    app.state.workflow_service = workflow_service
    app.state.run_event_stream_service = run_event_stream_service
    app.state.tool_registry = tool_registry
    app.state.readiness_service = DatabaseReadinessService(database)
    app.add_middleware(CorrelationIdMiddleware)
    register_exception_handlers(app)
    app.include_router(api_router)
    return app
