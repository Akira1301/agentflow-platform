import logging
from collections.abc import Mapping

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
from agentflow.knowledge.domain.errors import (
    DocumentNotFoundError,
    DocumentStatusTransitionError,
    DuplicateDocumentError,
    KnowledgeBaseNotFoundError,
    KnowledgeIndexingError,
    KnowledgeValidationError,
)
from agentflow.runs.domain.errors import (
    RunAgentNotActiveError,
    RunAgentNotFoundError,
    RunNotFoundError,
    RunStatusTransitionError,
    RunStepStatusTransitionError,
    RunValidationError,
    RunVersionConflictError,
)

logger = logging.getLogger(__name__)


def _error_response(
    request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
    headers: Mapping[str, str] | None = None,
) -> JSONResponse:
    return JSONResponse(
        status_code=status_code,
        headers=headers,
        content={
            "error": {
                "code": code,
                "message": message,
                "correlation_id": getattr(request.state, "correlation_id", None),
            }
        },
    )


def register_exception_handlers(app: FastAPI) -> None:
    @app.exception_handler(KnowledgeBaseNotFoundError)
    async def knowledge_base_not_found_handler(
        request: Request, exc: KnowledgeBaseNotFoundError
    ) -> JSONResponse:
        return _error_response(
            request,
            status_code=404,
            code="knowledge_base_not_found",
            message=str(exc),
        )

    @app.exception_handler(DocumentNotFoundError)
    async def document_not_found_handler(
        request: Request, exc: DocumentNotFoundError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=404, code="document_not_found", message=str(exc)
        )

    @app.exception_handler(DuplicateDocumentError)
    async def duplicate_document_handler(
        request: Request, exc: DuplicateDocumentError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=409, code="duplicate_document", message=str(exc)
        )

    @app.exception_handler(DocumentStatusTransitionError)
    async def document_state_handler(
        request: Request, exc: DocumentStatusTransitionError
    ) -> JSONResponse:
        return _error_response(
            request,
            status_code=409,
            code="document_state_conflict",
            message=str(exc),
        )

    @app.exception_handler(KnowledgeValidationError)
    async def knowledge_validation_handler(
        request: Request, exc: KnowledgeValidationError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=422, code="validation_error", message=str(exc)
        )

    @app.exception_handler(KnowledgeIndexingError)
    async def knowledge_indexing_handler(
        request: Request, exc: KnowledgeIndexingError
    ) -> JSONResponse:
        return _error_response(
            request,
            status_code=503,
            code="knowledge_indexing_unavailable",
            message=str(exc),
        )

    @app.exception_handler(RunNotFoundError)
    async def run_not_found_handler(
        request: Request, exc: RunNotFoundError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=404, code="run_not_found", message=str(exc)
        )

    @app.exception_handler(RunAgentNotFoundError)
    async def run_agent_not_found_handler(
        request: Request, exc: RunAgentNotFoundError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=404, code="agent_not_found", message=str(exc)
        )

    @app.exception_handler(RunVersionConflictError)
    async def run_version_conflict_handler(
        request: Request, exc: RunVersionConflictError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=409, code="version_conflict", message=str(exc)
        )

    @app.exception_handler(RunAgentNotActiveError)
    @app.exception_handler(RunStatusTransitionError)
    @app.exception_handler(RunStepStatusTransitionError)
    async def run_state_conflict_handler(
        request: Request,
        exc: RunAgentNotActiveError
        | RunStatusTransitionError
        | RunStepStatusTransitionError,
    ) -> JSONResponse:
        return _error_response(
            request, status_code=409, code="run_state_conflict", message=str(exc)
        )

    @app.exception_handler(RunValidationError)
    async def run_validation_handler(
        request: Request, exc: RunValidationError
    ) -> JSONResponse:
        return _error_response(
            request, status_code=422, code="validation_error", message=str(exc)
        )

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
            headers=exc.headers,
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
