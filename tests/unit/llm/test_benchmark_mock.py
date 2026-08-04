import json

import httpx
from loadtests.mock_llm import app


async def request_completion(
    *, model: str, schema_name: str, user_input: str = "benchmark"
) -> httpx.Response:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://benchmark"
    ) as client:
        return await client.post(
            "/v1/chat/completions",
            json={
                "model": model,
                "messages": [{"role": "user", "content": user_input}],
                "response_format": {
                    "type": "json_schema",
                    "json_schema": {"name": schema_name},
                },
            },
        )


async def test_benchmark_mock_returns_deterministic_structured_output() -> None:
    response = await request_completion(
        model="benchmark-normal", schema_name="agent_plan"
    )

    assert response.status_code == 200
    content = json.loads(response.json()["choices"][0]["message"]["content"])
    assert content["steps"]
    assert response.json()["usage"]["total_tokens"] > 0


async def test_benchmark_mock_configures_sql_timeout_action() -> None:
    response = await request_completion(
        model="benchmark-tool-timeout", schema_name="agent_action"
    )

    content = json.loads(response.json()["choices"][0]["message"]["content"])
    assert content["tool_name"] == "execute_readonly_sql"
    assert content["arguments"]["query"] == "SELECT pg_sleep(1)"


async def test_benchmark_mock_injects_llm_error() -> None:
    response = await request_completion(
        model="benchmark-error", schema_name="agent_plan"
    )

    assert response.status_code == 503
