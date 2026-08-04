import asyncio
import signal
from collections.abc import Callable

from agentflow.core.config import Settings, get_settings
from agentflow.core.logging import configure_logging
from agentflow.infrastructure.database.connection import Database
from agentflow.messaging.kafka import KafkaProducer
from agentflow.messaging.outbox_repository import SqlAlchemyOutboxStore
from agentflow.messaging.outbox_service import OutboxPublisher
from agentflow.observability.server import MetricsServer
from agentflow.observability.tracing import configure_tracing


async def run_outbox_publisher(settings: Settings, stop_event: asyncio.Event) -> None:
    configure_tracing(
        service_name="agentflow-outbox-publisher",
        enabled=settings.otel_enabled,
        endpoint=(
            None
            if settings.otel_exporter_otlp_endpoint is None
            else str(settings.otel_exporter_otlp_endpoint)
        ),
    )
    configure_logging(settings.log_level)
    metrics_server = MetricsServer(settings.metrics_port)
    database = Database(str(settings.database_url))
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-outbox",
        request_timeout_seconds=settings.kafka_request_timeout_seconds,
    )
    publisher = OutboxPublisher(
        store=SqlAlchemyOutboxStore(database.session_factory),
        producer=producer,
        requested_topic=settings.kafka_run_requested_topic,
        events_topic=settings.kafka_run_events_topic,
        analytics_topic=settings.kafka_analytics_topic,
        batch_size=settings.outbox_batch_size,
        poll_interval_seconds=settings.outbox_poll_interval_seconds,
        retry_base_delay_seconds=settings.outbox_retry_base_delay_seconds,
        retry_max_delay_seconds=settings.outbox_retry_max_delay_seconds,
        lock_timeout_seconds=settings.outbox_lock_timeout_seconds,
    )
    try:
        await producer.start()
        await publisher.run(stop_event)
    finally:
        try:
            await producer.stop()
        finally:
            try:
                await database.close()
            finally:
                metrics_server.close()


async def _main() -> None:
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    stop: Callable[[], None] = stop_event.set
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_name, stop)
        except NotImplementedError:
            pass
    await run_outbox_publisher(get_settings(), stop_event)


def main() -> None:
    asyncio.run(_main())


if __name__ == "__main__":
    main()
