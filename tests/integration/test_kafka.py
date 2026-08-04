import asyncio
import os
from uuid import uuid4

import pytest

from agentflow.messaging.kafka import KafkaConsumer, KafkaProducer
from agentflow.messaging.publisher import RunMessagePublisher
from agentflow.messaging.serialization import deserialize_run_requested
from agentflow.runs.domain.entities import Run

pytestmark = pytest.mark.integration


async def test_kafka_message_is_redelivered_until_manually_committed() -> None:
    bootstrap_servers = os.getenv("AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS")
    if bootstrap_servers is None:
        pytest.skip("AGENTFLOW_KAFKA_BOOTSTRAP_SERVERS is not configured")
    suffix = uuid4().hex
    topic = f"agentflow.integration.{suffix}"
    group_id = f"agentflow-integration-{suffix}"
    run = Run.create(agent_id=uuid4(), input={}, max_steps=5)
    correlation_id = uuid4()
    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        client_id=f"integration-producer-{suffix}",
        request_timeout_seconds=10,
    )
    await producer.start()
    try:
        publisher = RunMessagePublisher(
            producer,
            requested_topic=topic,
            events_topic=f"{topic}.events",
            dead_letter_topic=f"{topic}.dlq",
        )
        event_id = await publisher.publish_requested(run, correlation_id=correlation_id)
    finally:
        await producer.stop()

    first = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        client_id=f"integration-consumer-first-{suffix}",
        group_id=group_id,
        max_poll_interval_seconds=60,
    )
    await first.start()
    try:
        async with asyncio.timeout(15):
            first_delivery = await first.getone()
    finally:
        await first.stop()

    second = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        client_id=f"integration-consumer-second-{suffix}",
        group_id=group_id,
        max_poll_interval_seconds=60,
    )
    await second.start()
    try:
        async with asyncio.timeout(15):
            redelivery = await second.getone()
        assert redelivery.offset == first_delivery.offset
        assert redelivery.value == first_delivery.value
        envelope = deserialize_run_requested(redelivery.value)
        assert envelope.event_id == event_id
        assert envelope.correlation_id == correlation_id
        assert envelope.payload.run_id == run.id
        await second.commit(redelivery)
    finally:
        await second.stop()

    third = KafkaConsumer(
        topic,
        bootstrap_servers=bootstrap_servers,
        client_id=f"integration-consumer-third-{suffix}",
        group_id=group_id,
        max_poll_interval_seconds=60,
    )
    await third.start()
    try:
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(2):
                await third.getone()
    finally:
        await third.stop()
