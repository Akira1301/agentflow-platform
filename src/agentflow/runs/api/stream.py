from hmac import compare_digest
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from starlette.background import BackgroundTask

from agentflow.runs.domain.errors import RunNotFoundError
from agentflow.runs.streaming import SSEConnectionLimitExceededError

router = APIRouter(prefix="/api/v1/runs", tags=["runs"])


@router.get("/{run_id}/stream", include_in_schema=True)
async def stream_run_events(
    run_id: UUID,
    request: Request,
    authorization: Annotated[str | None, Header()] = None,
    last_event_id: Annotated[str | None, Header(alias="Last-Event-ID")] = None,
) -> StreamingResponse:
    _authorize(authorization, request)
    after_id = _parse_last_event_id(last_event_id)
    service = request.app.state.run_event_stream_service
    if not await service.run_exists(run_id):
        raise RunNotFoundError(run_id)
    try:
        await service.acquire_connection()
    except SSEConnectionLimitExceededError as error:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many active SSE connections",
            headers={"Retry-After": "5"},
        ) from error

    return StreamingResponse(
        service.stream(run_id, after_id=after_id, disconnect=request),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
        background=BackgroundTask(service.release_connection),
    )


def _authorize(authorization: str | None, request: Request) -> None:
    expected = request.app.state.settings.sse_access_token.get_secret_value()
    scheme, _, token = (authorization or "").partition(" ")
    if scheme.lower() != "bearer" or not token or not compare_digest(token, expected):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Valid Bearer credentials are required",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _parse_last_event_id(value: str | None) -> int:
    if value is None:
        return 0
    try:
        event_id = int(value)
    except ValueError as error:
        raise HTTPException(
            status_code=400, detail="Last-Event-ID must be an integer"
        ) from error
    if event_id < 0:
        raise HTTPException(
            status_code=400, detail="Last-Event-ID must not be negative"
        )
    return event_id
