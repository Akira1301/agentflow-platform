import json
import logging

from opentelemetry.trace import (
    NonRecordingSpan,
    SpanContext,
    TraceFlags,
    use_span,
)

from agentflow.core.logging import JsonFormatter
from agentflow.core.middleware import correlation_id_context


def test_json_log_contains_correlation_and_trace_ids() -> None:
    correlation_token = correlation_id_context.set("correlation-test")
    context = SpanContext(
        trace_id=0x1234567890ABCDEF1234567890ABCDEF,
        span_id=0x1234567890ABCDEF,
        is_remote=False,
        trace_flags=TraceFlags.SAMPLED,
    )
    try:
        with use_span(NonRecordingSpan(context)):
            payload = json.loads(
                JsonFormatter().format(logging.makeLogRecord({"msg": "hello"}))
            )
    finally:
        correlation_id_context.reset(correlation_token)

    assert payload["correlation_id"] == "correlation-test"
    assert payload["trace_id"] == "1234567890abcdef1234567890abcdef"
