import asyncio
import json
import os
import re
from typing import Any
from uuid import uuid4

import uvicorn
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field


class ChatRequest(BaseModel):
    model: str
    messages: list[dict[str, Any]] = Field(default_factory=list)
    response_format: dict[str, Any] | None = None


app = FastAPI(title="AgentFlow benchmark LLM")


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/chat/completions")
async def completion(request: ChatRequest) -> dict[str, Any]:
    if request.model == "benchmark-error":
        raise HTTPException(status_code=503, detail="Injected benchmark LLM error")
    if request.model in {"benchmark-slow", "benchmark-restart"}:
        await asyncio.sleep(float(os.getenv("BENCHMARK_LLM_DELAY_SECONDS", "2")))

    schema_name = _schema_name(request)
    content = _content(schema_name, request)
    serialized = json.dumps(content)
    prompt_tokens = max(1, sum(len(str(item)) for item in request.messages) // 4)
    completion_tokens = max(1, len(serialized) // 4)
    return {
        "id": f"benchmark-{uuid4()}",
        "model": request.model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": serialized},
                "finish_reason": "stop",
            }
        ],
        "usage": {
            "prompt_tokens": prompt_tokens,
            "completion_tokens": completion_tokens,
            "total_tokens": prompt_tokens + completion_tokens,
        },
    }


def _schema_name(request: ChatRequest) -> str:
    if request.response_format is None:
        return "completion"
    schema = request.response_format.get("json_schema", {})
    return str(schema.get("name", "completion"))


def _content(schema_name: str, request: ChatRequest) -> dict[str, Any]:
    if schema_name == "agent_plan":
        return {
            "steps": ["Inspect the request", "Produce a concise answer"],
            "rationale": "Deterministic benchmark plan",
        }
    if schema_name == "agent_action":
        return _action(request)
    if schema_name == "final_answer":
        return {
            "summary": "Benchmark request completed",
            "evidence": ["Deterministic load-test response"],
            "recommendations": ["Compare the captured metrics with the baseline"],
            "confidence": 0.9,
            "citations": [],
        }
    return {"message": "benchmark response"}


def _action(request: ChatRequest) -> dict[str, Any]:
    if request.model == "benchmark-tool-timeout":
        return {
            "action": "call_tool",
            "reason": "Exercise the SQL statement timeout",
            "tool_name": "execute_readonly_sql",
            "arguments": {
                "connection_alias": "main",
                "query": "SELECT pg_sleep(1)",
                "max_rows": 1,
            },
        }
    if request.model == "benchmark-qdrant":
        return {
            "action": "call_tool",
            "reason": "Exercise unavailable vector storage",
            "tool_name": "search_knowledge",
            "arguments": {
                "knowledge_base_id": _knowledge_base_id(request.messages),
                "query": "benchmark query",
                "top_k": 3,
            },
        }
    return {"action": "finish", "reason": "The benchmark answer is ready"}


def _knowledge_base_id(messages: list[dict[str, Any]]) -> str:
    text = " ".join(str(message.get("content", "")) for message in messages)
    match = re.search(
        r'knowledge_base_id[\\"\'\s:]+([0-9a-fA-F-]{36})',
        text,
    )
    if match is None:
        raise HTTPException(
            status_code=422,
            detail="knowledge_base_id is required for benchmark-qdrant",
        )
    return match.group(1)


if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=8080, log_level="warning")
