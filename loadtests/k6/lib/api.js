import http from "k6/http";
import { check, sleep } from "k6";
import {
  BASE_URL,
  CANCEL_RUNS,
  EXPECTED_STATUS,
  POLL_INTERVAL_SECONDS,
  RUN_TIMEOUT_SECONDS,
  headers,
} from "./config.js";
import {
  samplePlatformMetrics,
  workflowDuration,
  workflowErrors,
  workflowsCompleted,
} from "./metrics.js";

const terminalStatuses = new Set(["completed", "failed", "cancelled", "timed_out"]);

export function post(path, body, endpoint) {
  return http.post(`${BASE_URL}${path}`, JSON.stringify(body), {
    headers,
    tags: { endpoint },
  });
}

export function createAgent(model, toolNames) {
  const response = post(
    "/agents",
    {
      name: `benchmark-${model}-${Date.now()}`,
      description: "Ephemeral k6 benchmark agent",
      system_prompt: "Return only safe benchmark output.",
      model,
      temperature: 0,
      max_steps: 10,
      timeout_seconds: Math.min(3600, Math.max(5, RUN_TIMEOUT_SECONDS)),
      tool_names: toolNames,
    },
    "create_agent",
  );
  if (!check(response, { "agent created": (r) => r.status === 201 })) {
    throw new Error(`Unable to create benchmark agent: ${response.status} ${response.body}`);
  }
  const agent = response.json();
  const activated = post(
    `/agents/${agent.id}/activate`,
    { version: agent.version },
    "activate_agent",
  );
  if (!check(activated, { "agent activated": (r) => r.status === 200 })) {
    throw new Error(`Unable to activate benchmark agent: ${activated.body}`);
  }
  return activated.json();
}

export function createKnowledgeBase() {
  const response = post(
    "/api/v1/knowledge-bases",
    {
      name: `benchmark-qdrant-${Date.now()}`,
      description: "Qdrant failure benchmark",
      embedding_model: "benchmark-embedding",
    },
    "create_knowledge_base",
  );
  if (!check(response, { "knowledge base created": (r) => r.status === 201 })) {
    throw new Error(`Unable to create benchmark knowledge base: ${response.body}`);
  }
  return response.json();
}

export function runWorkflow(agentId, input) {
  const startedAt = Date.now();
  const created = post(
    "/api/v1/runs",
    { agent_id: agentId, input },
    "create_run",
  );
  if (!check(created, { "run queued": (r) => r.status === 201 })) {
    workflowErrors.add(true);
    return null;
  }

  let run = created.json();
  if (CANCEL_RUNS) {
    const cancelled = post(
      `/api/v1/runs/${run.id}/cancel`,
      { version: run.version },
      "cancel_run",
    );
    if (cancelled.status === 200) run = cancelled.json();
  }

  const deadline = Date.now() + RUN_TIMEOUT_SECONDS * 1000;
  let pollNumber = 0;
  while (!terminalStatuses.has(run.status) && Date.now() < deadline) {
    sleep(POLL_INTERVAL_SECONDS);
    const response = http.get(`${BASE_URL}/api/v1/runs/${run.id}`, {
      headers,
      tags: { endpoint: "get_run" },
    });
    if (!check(response, { "run status fetched": (r) => r.status === 200 })) {
      workflowErrors.add(true);
      return null;
    }
    run = response.json();
    pollNumber += 1;
    if (__VU === 1 && pollNumber % 4 === 0) samplePlatformMetrics();
  }

  const successful = run.status === EXPECTED_STATUS;
  check(run, { [`run reached ${EXPECTED_STATUS}`]: () => successful });
  workflowErrors.add(!successful);
  workflowDuration.add(Date.now() - startedAt, { terminal_status: run.status });
  if (terminalStatuses.has(run.status)) workflowsCompleted.add(1);
  return run;
}
