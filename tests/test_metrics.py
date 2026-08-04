from httpx import AsyncClient


async def test_metrics_endpoint_exposes_http_collectors(client: AsyncClient) -> None:
    await client.get("/health")

    response = await client.get("/metrics")

    assert response.status_code == 200
    assert "agentflow_http_requests_total" in response.text
    assert "agentflow_http_request_duration_seconds" in response.text
    assert 'route="/health"' in response.text
    assert "run_id=" not in response.text
    assert "agent_id=" not in response.text
    assert "user_id=" not in response.text
