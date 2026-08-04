import asyncio
import os
from datetime import UTC, datetime, timedelta
from uuid import uuid4

import pytest

from agentflow.analytics.client import ClickHouseAnalyticsStore
from agentflow.analytics.consumer import AnalyticsConsumer
from agentflow.analytics.events import (
    LLMCallEvent,
    RunAnalyticsEvent,
    ToolCallEvent,
    WorkflowStepCompletedEvent,
)
from agentflow.messaging.kafka import KafkaConsumer, KafkaProducer

pytestmark = pytest.mark.integration


async def test_clickhouse_batch_insert_deduplication_and_aggregates() -> None:
    url = os.getenv("AGENTFLOW_CLICKHOUSE_URL")
    if url is None:
        pytest.skip("AGENTFLOW_CLICKHOUSE_URL is not configured")
    database = f"agentflow_test_{uuid4().hex}"
    store = ClickHouseAnalyticsStore(
        url=url,
        database=database,
        username=os.getenv("AGENTFLOW_CLICKHOUSE_USERNAME", "agentflow"),
        password=os.getenv("AGENTFLOW_CLICKHOUSE_PASSWORD", "agentflow"),
    )
    run_id = uuid4()
    agent_id = uuid4()
    created_at = datetime.now(UTC)
    run_event = RunAnalyticsEvent(
        run_id=run_id,
        agent_id=agent_id,
        status="completed",
        duration_ms=200,
        step_count=4,
        created_at=created_at,
    )
    events = [
        run_event,
        LLMCallEvent(
            run_id=run_id,
            agent_id=agent_id,
            provider="mock",
            model="model-a",
            prompt_tokens=100,
            completion_tokens=50,
            duration_ms=20,
            estimated_cost=0.01,
            status="completed",
            created_at=created_at,
        ),
        ToolCallEvent(
            run_id=run_id,
            agent_id=agent_id,
            tool_name="calculator",
            duration_ms=5,
            status="failed",
            retry_count=1,
            error_type="ToolExecutionError",
            created_at=created_at,
        ),
        WorkflowStepCompletedEvent(
            run_id=run_id,
            agent_id=agent_id,
            node_name="plan",
            sequence_number=1,
            duration_ms=10,
            created_at=created_at,
        ),
    ]
    try:
        await store.initialize()
        await store.insert(events)
        duplicate = run_event.model_copy(
            update={"created_at": created_at + timedelta(milliseconds=1)}
        )
        await store.insert([duplicate])

        overview = await store.overview()
        usage = await store.token_usage_by_model()
        tools = await store.tool_error_rates()

        assert overview["total_runs"] == 1
        assert overview["success_rate"] == 1
        assert overview["average_duration_ms"] == 200
        assert overview["average_steps"] == 4
        assert usage[0]["total_tokens"] == 150
        assert usage[0]["estimated_cost"] == 0.01
        assert tools[0]["error_rate"] == 1
    finally:
        await store.close()


async def test_kafka_analytics_event_is_consumed_into_clickhouse() -> None:
    clickhouse_url = os.getenv("AGENTFLOW_CLICKHOUSE_URL")
    kafka_servers = os.getenv("AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS")
    if clickhouse_url is None or kafka_servers is None:
        pytest.skip("ClickHouse and Kafka are required")
    suffix = uuid4().hex
    topic = f"agentflow.analytics.{suffix}"
    store = ClickHouseAnalyticsStore(
        url=clickhouse_url,
        database=f"agentflow_kafka_test_{suffix}",
        username=os.getenv("AGENTFLOW_CLICKHOUSE_USERNAME", "agentflow"),
        password=os.getenv("AGENTFLOW_CLICKHOUSE_PASSWORD", "agentflow"),
    )
    producer = KafkaProducer(
        bootstrap_servers=kafka_servers,
        client_id=f"analytics-producer-{suffix}",
        request_timeout_seconds=10,
    )
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=kafka_servers,
        client_id=f"analytics-consumer-{suffix}",
        group_id=f"analytics-group-{suffix}",
        max_poll_interval_seconds=60,
    )
    event = LLMCallEvent(
        run_id=uuid4(),
        agent_id=uuid4(),
        provider="mock",
        model="kafka-model",
        prompt_tokens=12,
        completion_tokens=3,
        duration_ms=4,
        status="completed",
    )
    try:
        await store.initialize()
        await producer.start()
        await producer.publish(
            topic,
            key=str(event.event_id).encode(),
            value=event.model_dump_json().encode(),
        )
        await consumer.start()
        async with asyncio.timeout(15):
            message = await consumer.getone()
        await AnalyticsConsumer(
            consumer=consumer,
            store=store,
            batch_size=1,
        )._process_batch(message)

        usage = await store.token_usage_by_model()
        assert usage[0]["model"] == "kafka-model"
        assert usage[0]["total_tokens"] == 15
    finally:
        await consumer.stop()
        await producer.stop()
        await store.close()
