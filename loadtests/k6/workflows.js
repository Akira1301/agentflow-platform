import {
  BENCHMARK_MODEL,
  KNOWLEDGE_BASE_ID,
  MAX_DURATION,
  VUS,
  WORKFLOWS,
  workflowThresholds,
} from "./lib/config.js";
import { createAgent, createKnowledgeBase, runWorkflow } from "./lib/api.js";
import { samplePlatformMetrics } from "./lib/metrics.js";

export const options = {
  scenarios: {
    workflow_batch: {
      executor: "shared-iterations",
      vus: VUS,
      iterations: WORKFLOWS,
      maxDuration: MAX_DURATION,
    },
  },
  thresholds: workflowThresholds,
  summaryTrendStats: ["avg", "min", "med", "p(50)", "p(95)", "p(99)", "max"],
};

export function setup() {
  const tools = [];
  const data = {};
  if (BENCHMARK_MODEL === "benchmark-tool-timeout") tools.push("execute_readonly_sql");
  if (BENCHMARK_MODEL === "benchmark-qdrant") {
    tools.push("search_knowledge");
    data.knowledgeBase = KNOWLEDGE_BASE_ID
      ? { id: KNOWLEDGE_BASE_ID }
      : createKnowledgeBase();
  }
  data.agent = createAgent(BENCHMARK_MODEL, tools);
  return data;
}

export default function (data) {
  const input = { question: "Run the AgentFlow benchmark scenario" };
  if (data.knowledgeBase) input.knowledge_base_id = data.knowledgeBase.id;
  runWorkflow(data.agent.id, input);
}

export function teardown() {
  samplePlatformMetrics();
}
