export const BASE_URL = __ENV.BASE_URL || "http://app:8000";
export const PROMETHEUS_URL = __ENV.PROMETHEUS_URL || "http://prometheus:9090";
export const API_TOKEN = __ENV.API_TOKEN || "development-api-token";
export const VUS = Number(__ENV.VUS || 10);
export const WORKFLOWS = Number(__ENV.WORKFLOWS || VUS);
export const MAX_DURATION = __ENV.MAX_DURATION || "10m";
export const POLL_INTERVAL_SECONDS = Number(__ENV.POLL_INTERVAL_SECONDS || 0.25);
export const RUN_TIMEOUT_SECONDS = Number(__ENV.RUN_TIMEOUT_SECONDS || 300);
export const BENCHMARK_MODEL = __ENV.BENCHMARK_MODEL || "benchmark-normal";
export const KNOWLEDGE_BASE_ID = __ENV.KNOWLEDGE_BASE_ID || "";
export const EXPECTED_STATUS = __ENV.EXPECTED_STATUS || "completed";
export const METRICS_WINDOW = __ENV.METRICS_WINDOW || "15m";
export const CANCEL_RUNS = (__ENV.CANCEL_RUNS || "false").toLowerCase() === "true";

export const headers = {
  Authorization: `Bearer ${API_TOKEN}`,
  "Content-Type": "application/json",
};

export const thresholds = {
  http_req_failed: [`rate<${__ENV.MAX_ERROR_RATE || 0.01}`],
  http_req_duration: [
    `p(95)<${__ENV.HTTP_P95_MS || 1000}`,
    `p(99)<${__ENV.HTTP_P99_MS || 2000}`,
  ],
  workflow_error_rate: [`rate<${__ENV.MAX_WORKFLOW_ERROR_RATE || 0.01}`],
};

export const workflowThresholds = {
  ...thresholds,
  iterations: [`count>=${WORKFLOWS}`],
  workflows_completed: [`count>=${WORKFLOWS}`],
};
