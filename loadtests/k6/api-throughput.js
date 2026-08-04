import http from "k6/http";
import { sleep } from "k6";
import { BASE_URL, VUS, headers, thresholds } from "./lib/config.js";
import { createAgent } from "./lib/api.js";
import { samplePlatformMetrics } from "./lib/metrics.js";

export const options = {
  scenarios: {
    create_and_poll: {
      executor: "constant-vus",
      vus: VUS,
      duration: __ENV.DURATION || "2m",
    },
  },
  thresholds,
  summaryTrendStats: ["avg", "min", "med", "p(50)", "p(95)", "p(99)", "max"],
};

export function setup() {
  return { agent: createAgent("benchmark-normal", []) };
}

export default function (data) {
  const created = http.post(
    `${BASE_URL}/api/v1/runs`,
    JSON.stringify({ agent_id: data.agent.id, input: { question: "throughput" } }),
    { headers, tags: { endpoint: "create_run" } },
  );
  if (created.status === 201) {
    http.get(`${BASE_URL}/api/v1/runs/${created.json().id}`, {
      headers,
      tags: { endpoint: "get_run" },
    });
  }
  if (__VU === 1 && __ITER % 10 === 0) samplePlatformMetrics();
  sleep(Number(__ENV.ITERATION_PAUSE_SECONDS || 0.1));
}
