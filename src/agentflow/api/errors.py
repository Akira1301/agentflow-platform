import logging

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from agentflow.agents.domain.errors import (
    ActiveAgentDeletionError,
    AgentNotFoundError,
    AgentStatusTransitionError,
    AgentValidationError,
    AgentVersionConflictError,
)

logger = logging.getLogger(__name__)


def _error_response(
    request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        content={
            "error": {
                "code": code,
                "message": message,
                "correlation_id": getattr(request.state, "correlation_id", None),
            }
        },
    )


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(AgentNotFoundError)
    async def agent_not_found_handler(
        request: Request, exc: AgentNotFoundError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=404, code="agent_not_found", message=str(exc)
        )

    @app.exception_handler(AgentVersionConflictError)
    async def agent_version_conflict_handler(
        request: Request, exc: AgentVersionConflictError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=409, code="version_conflict", message=str(exc)
        )

    @app.exception_handler(AgentStatusTransitionError)
    @app.exception_handler(ActiveAgentDeletionError)
    async def agent_state_conflict_handler(
        request: Request,
        exc: AgentStatusTransitionError | ActiveAgentDeletionError,
    ) -> JSONResponse:
        return _error_response(
            request, status_code=409, code="agent_state_conflict", message=str(exc)
        )

    @app.exception_handler(AgentValidationError)
    async def agent_validation_handler(
        request: Request, exc: AgentValidationError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=422, code="validation_error", message=str(exc)
        )

    @app.exception_handler(StarletteHTTPException)
    async def http_exception_handler(
        request: Request, exc: StarletteHTTPException
    ) -> JSONResponse:
        return _error_response(
            request,
            status_code=exc.status_code,
            code="http_error",
            message=str(exc.detail),
        )

    @app.exception_handler(RequestValidationError)
    async def validation_exception_handler(
        request: Request, _: RequestValidationError
    ) -> JSONResponse:
        return _error_response(
            request,
            status_code=422,
            code="validation_error",
            message="Request validation failed",
        )

    @app.exception_handler(Exception)
    async def unexpected_exception_handler(
        request: Request, exc: Exception
    ) -> JSONResponse:
        logger.exception("Unhandled application error", exc_info=exc)
        return _error_response(
            request,
            status_code=500,
            code="internal_error",
            message="Internal server error",
        )
