import argparse
import asyncio
from uuid import UUID, uuid4

from aiokafka import AIOKafkaProducer

from agentflow.messaging.contracts import (
    RUN_REQUESTED,
    MessageEnvelope,
    RunRequestedPayload,
)
from agentflow.messaging.serialization import serialize_message


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Publish the same agent.run.requested event more than once"
    )
    parser.add_argument("--bootstrap-servers", default="kafka:29092")
    parser.add_argument("--topic", default=RUN_REQUESTED)
    parser.add_argument("--run-id", type=UUID, required=True)
    parser.add_argument("--agent-id", type=UUID, required=True)
    parser.add_argument("--event-id", type=UUID, default=uuid4())
    parser.add_argument("--count", type=int, default=2)
    return parser.parse_args()


async def publish(args: argparse.Namespace) -> None:
    if args.count < 2:
        raise ValueError("--count must be at least 2")
    message = MessageEnvelope(
        event_id=args.event_id,
        message_type=RUN_REQUESTED,
        correlation_id=uuid4(),
        payload=RunRequestedPayload(run_id=args.run_id, agent_id=args.agent_id),
    )
    producer = AIOKafkaProducer(bootstrap_servers=args.bootstrap_servers)
    await producer.start()
    try:
        value = serialize_message(message)
        for _ in range(args.count):
            await producer.send_and_wait(
                args.topic,
                key=str(args.run_id).encode(),
                value=value,
            )
    finally:
        await producer.stop()
    print(f"Published event {args.event_id} {args.count} times")


if __name__ == "__main__":
    asyncio.run(publish(parse_args()))
