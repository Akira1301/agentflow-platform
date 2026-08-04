import asyncio
import signal
from collections.abc import Callable

from agentflow.analytics.client import ClickHouseAnalyticsStore
from agentflow.analytics.consumer import AnalyticsConsumer
from agentflow.core.config import Settings, get_settings
from agentflow.core.logging import configure_logging
from agentflow.messaging.kafka import KafkaConsumer
from agentflow.observability.server import MetricsServer
from agentflow.observability.tracing import configure_tracing


async def run_analytics_worker(settings: Settings, stop_event: asyncio.Event) -> None:
    configure_tracing(
        service_name="agentflow-analytics-worker",
        enabled=settings.otel_enabled,
        endpoint=(
            None
            if settings.otel_exporter_otlp_endpoint is None
            else str(settings.otel_exporter_otlp_endpoint)
        ),
    )
    configure_logging(settings.log_level)
    metrics_server = MetricsServer(settings.metrics_port)
    store = ClickHouseAnalyticsStore(
        url=str(settings.clickhouse_url),
        database=settings.clickhouse_database,
        username=settings.clickhouse_username,
        password=settings.clickhouse_password.get_secret_value(),
        timeout_seconds=settings.clickhouse_timeout_seconds,
    )
    consumer = KafkaConsumer(
        (settings.kafka_analytics_topic, settings.kafka_run_events_topic),
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-analytics",
        group_id=settings.kafka_analytics_consumer_group,
        max_poll_interval_seconds=settings.kafka_max_poll_interval_seconds,
    )
    service = AnalyticsConsumer(
        consumer=consumer,
        store=store,
        batch_size=settings.analytics_batch_size,
        batch_wait_seconds=settings.analytics_batch_wait_seconds,
        max_retries=settings.analytics_max_retries,
        retry_base_delay_seconds=settings.analytics_retry_base_delay_seconds,
    )
    try:
        await store.initialize()
        await consumer.start()
        await service.run(stop_event)
    finally:
        try:
            await consumer.stop()
        finally:
            try:
                await store.close()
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
    await run_analytics_worker(get_settings(), stop_event)


def main() -> None:
    asyncio.run(_main())


if __name__ == "__main__":
    main()
