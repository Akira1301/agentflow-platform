from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from agentflow.api.errors import register_exception_handlers
from agentflow.api.router import api_router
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
from agentflow.services.readiness import DatabaseReadinessService
from agentflow.tools import ToolRegistry, register_builtin_tools
from agentflow.tools.sqlalchemy import SqlAlchemyToolCallRecorder
from agentflow.workflows.service import WorkflowExecutionService
from agentflow.workflows.sqlalchemy import SqlAlchemyWorkflowPersistence


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)
    database = Database(str(settings.database_url))
    llm_provider = create_llm_provider(settings)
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
    )
    register_builtin_tools(tool_registry)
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
                        await database.close()

    app = FastAPI(
        title=settings.app_name,
        debug=settings.debug,
        version="0.1.0",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.database = database
    app.state.llm_provider = llm_provider
    app.state.embedding_provider = embedding_provider
    app.state.vector_store = vector_store
    app.state.knowledge_search_service = knowledge_search_service
    app.state.workflow_service = workflow_service
    app.state.tool_registry = tool_registry
    app.state.readiness_service = DatabaseReadinessService(database)
    app.add_middleware(CorrelationIdMiddleware)
    register_exception_handlers(app)
    app.include_router(api_router)
    return app
