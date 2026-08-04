import http from "k6/http";
import { Counter, Gauge, Rate, Trend } from "k6/metrics";
import { METRICS_WINDOW, PROMETHEUS_URL } from "./config.js";

export const workflowDuration = new Trend("workflow_duration_ms", true);
export const workflowErrors = new Rate("workflow_error_rate");
export const workflowsCompleted = new Counter("workflows_completed");
export const activeRuns = new Gauge("platform_active_runs");
export const kafkaConsumerLag = new Gauge("platform_kafka_consumer_lag");
export const retryCount = new Gauge("platform_retry_count");
export const cacheHitRatio = new Gauge("platform_cache_hit_ratio");

function query(expression) {
  const response = http.get(
    `${PROMETHEUS_URL}/api/v1/query?query=${encodeURIComponent(expression)}`,
    { tags: { endpoint: "prometheus_query" } },
  );
  if (response.status !== 200) return null;
  const body = response.json();
  const value = body && body.data && body.data.result[0];
  return value ? Number(value.value[1]) : null;
}

export function samplePlatformMetrics() {
  const active = query("sum(agentflow_active_runs)");
  const lag = query("sum(agentflow_kafka_consumer_lag)");
  const retries = query(
    `sum(increase(agentflow_retries_total[${METRICS_WINDOW}]))`,
  );
  const hitRatio = query(
    `sum(increase(agentflow_idempotency_cache_requests_total{result="hit"}[${METRICS_WINDOW}])) / ` +
      `sum(increase(agentflow_idempotency_cache_requests_total{result=~"hit|miss"}[${METRICS_WINDOW}]))`,
  );
  if (active !== null) activeRuns.add(active);
  if (lag !== null) kafkaConsumerLag.add(lag);
  if (retries !== null) retryCount.add(retries);
  if (hitRatio !== null && Number.isFinite(hitRatio)) cacheHitRatio.add(hitRatio);
}
