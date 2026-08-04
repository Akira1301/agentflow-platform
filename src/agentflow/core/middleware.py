from contextvars import ContextVar
from time import perf_counter
from uuid import UUID, uuid4

from opentelemetry.trace import SpanKind, Status, StatusCode
from starlette.datastructures import MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from agentflow.observability.metrics import HTTP_DURATION, HTTP_REQUESTS
from agentflow.observability.tracing import current_trace_id, tracer

correlation_id_context: ContextVar[str | None] = ContextVar(
    "correlation_id", default=None
)


def _valid_correlation_id(value: str | None) -> str:
    if value is None:
        return str(uuid4())
    try:
        return str(UUID(value))
    except ValueError:
        return str(uuid4())


class CorrelationIdMiddleware:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        headers = dict(scope.get("headers", []))
        correlation_id = _valid_correlation_id(
            headers.get(b"x-correlation-id", b"").decode() or None
        )
        scope.setdefault("state", {})["correlation_id"] = correlation_id
        token = correlation_id_context.set(correlation_id)
        method = scope.get("method", "UNKNOWN")
        status_code = 500
        started_at = perf_counter()

        async def send_with_correlation_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = message["status"]
                response_headers = MutableHeaders(scope=message)
                response_headers["X-Correlation-ID"] = correlation_id
                trace_id = current_trace_id()
                if trace_id:
                    response_headers["X-Trace-ID"] = trace_id
            await send(message)

        try:
            with tracer(__name__).start_as_current_span(
                "http.request", kind=SpanKind.SERVER
            ) as span:
                span.set_attribute("http.request.method", method)
                try:
                    await self.app(scope, receive, send_with_correlation_id)
                except Exception as error:
                    span.record_exception(error)
                    span.set_status(Status(StatusCode.ERROR))
                    raise
                finally:
                    route_object = scope.get("route")
                    route = getattr(route_object, "path", "unmatched")
                    span.update_name(f"{method} {route}")
                    span.set_attribute("http.route", route)
                    span.set_attribute("http.response.status_code", status_code)
                    HTTP_REQUESTS.labels(method, route, str(status_code)).inc()
                    HTTP_DURATION.labels(method, route).observe(
                        perf_counter() - started_at
                    )
        finally:
            correlation_id_context.reset(token)
