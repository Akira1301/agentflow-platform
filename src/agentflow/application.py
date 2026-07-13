from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI

from agentflow.api.errors import register_exception_handlers
from agentflow.api.router import api_router
from agentflow.core.config import Settings, get_settings
from agentflow.core.logging import configure_logging
from agentflow.core.middleware import CorrelationIdMiddleware
from agentflow.infrastructure.database.connection import Database
from agentflow.services.readiness import DatabaseReadinessService


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)
    database = Database(str(settings.database_url))

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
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
    app.state.readiness_service = DatabaseReadinessService(database)
    app.add_middleware(CorrelationIdMiddleware)
    register_exception_handlers(app)
    app.include_router(api_router)
    return app
