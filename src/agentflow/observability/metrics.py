from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS = Counter(
    "agentflow_http_requests_total",
    "HTTP requests",
    ("method", "route", "status"),
)
HTTP_DURATION = Histogram(
    "agentflow_http_request_duration_seconds",
    "HTTP request duration",
    ("method", "route"),
)
ACTIVE_RUNS = Gauge("agentflow_active_runs", "Currently executing agent runs")
RUN_DURATION = Histogram("agentflow_run_duration_seconds", "Agent workflow duration")
COMPLETED_RUNS = Counter("agentflow_completed_runs_total", "Completed agent runs")
FAILED_RUNS = Counter("agentflow_failed_runs_total", "Failed agent runs")
TOOL_CALL_DURATION = Histogram(
    "agentflow_tool_call_duration_seconds",
    "Tool call duration",
    ("tool", "status"),
)
TOOL_CALL_ERRORS = Counter(
    "agentflow_tool_call_errors_total",
    "Tool call errors",
    ("tool", "error_type"),
)
LLM_CALL_DURATION = Histogram(
    "agentflow_llm_call_duration_seconds",
    "LLM call duration",
    ("provider", "model", "status"),
)
LLM_CALL_ERRORS = Counter(
    "agentflow_llm_call_errors_total",
    "LLM call errors",
    ("provider", "error_type"),
)
TOKEN_USAGE = Counter(
    "agentflow_llm_tokens_total",
    "LLM token usage",
    ("provider", "model", "token_type"),
)
KAFKA_CONSUMER_LAG = Gauge(
    "agentflow_kafka_consumer_lag",
    "Kafka consumer lag",
    ("topic", "consumer_group", "partition"),
)
OUTBOX_PENDING = Gauge(
    "agentflow_outbox_pending_events", "Pending transactional outbox events"
)
RETRIES = Counter(
    "agentflow_retries_total",
    "Retry attempts by component",
    ("component",),
)
IDEMPOTENCY_CACHE_REQUESTS = Counter(
    "agentflow_idempotency_cache_requests_total",
    "Redis idempotency lookups by result",
    ("result",),
)
