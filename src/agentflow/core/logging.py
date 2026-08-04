import json
import logging
from datetime import UTC, datetime
from typing import Any

from agentflow.core.middleware import correlation_id_context
from agentflow.observability.tracing import current_trace_id


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        correlation_id = getattr(record, "correlation_id", None)
        correlation_id = correlation_id or correlation_id_context.get()
        if correlation_id:
            payload["correlation_id"] = correlation_id
        trace_id = current_trace_id()
        if trace_id:
            payload["trace_id"] = trace_id
        tool_data = getattr(record, "tool_data", None)
        if tool_data is not None:
            payload["tool"] = tool_data
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False)


def configure_logging(log_level: str) -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    logging.basicConfig(
        level=log_level.upper(),
        handlers=[handler],
        force=True,
    )
