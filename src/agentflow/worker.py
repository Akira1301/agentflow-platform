import asyncio
import signal
from collections.abc import Callable

from agentflow.analytics.llm import InstrumentedLLMProvider
from agentflow.analytics.publisher import KafkaAnalyticsEventSink
from agentflow.coordination.redis import RedisRunCoordinationStore
from agentflow.core.config import Settings, get_settings
from agentflow.core.logging import configure_logging
from agentflow.infrastructure.database.connection import Database
from agentflow.knowledge.application.search import KnowledgeSearchService
from agentflow.knowledge.embeddings.factory import create_embedding_provider
from agentflow.knowledge.infrastructure.lookup import SqlAlchemyKnowledgeBaseLoader
from agentflow.knowledge.infrastructure.qdrant import QdrantVectorStore
from agentflow.knowledge.tool import SearchKnowledgeTool
from agentflow.llm.factory import create_llm_provider
from agentflow.messaging.kafka import KafkaConsumer, KafkaProducer
from agentflow.messaging.publisher import RunMessagePublisher
from agentflow.messaging.recovery import StuckRunRecoveryService
from agentflow.messaging.sqlalchemy import SqlAlchemyRunLoader
from agentflow.messaging.worker import RunWorker
from agentflow.observability.server import MetricsServer
from agentflow.observability.tracing import configure_tracing
from agentflow.tools import ToolRegistry, register_builtin_tools
from agentflow.tools.readonly_sql import build_execute_readonly_sql_tool
from agentflow.tools.sqlalchemy import SqlAlchemyToolCallRecorder
from agentflow.workflows.service import WorkflowExecutionService
from agentflow.workflows.sqlalchemy import SqlAlchemyWorkflowPersistence


async def run_worker(settings: Settings, stop_event: asyncio.Event) -> None:
    configure_tracing(
        service_name="agentflow-worker",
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
    coordination = RedisRunCoordinationStore(
        str(settings.redis_url),
        key_prefix=settings.redis_key_prefix,
        socket_timeout_seconds=settings.redis_socket_timeout_seconds,
    )
    raw_llm_provider = create_llm_provider(settings)
    embedding_provider = create_embedding_provider(settings)
    vector_store = QdrantVectorStore(
        url=str(settings.qdrant_url),
        api_key=(
            None
            if settings.qdrant_api_key is None
            else settings.qdrant_api_key.get_secret_value()
        ),
        timeout_seconds=settings.qdrant_timeout_seconds,
    )
    producer = KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-worker-producer",
        request_timeout_seconds=settings.kafka_request_timeout_seconds,
    )
    consumer = KafkaConsumer(
        settings.kafka_run_requested_topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        client_id=f"{settings.kafka_client_id}-worker-consumer",
        group_id=settings.kafka_consumer_group,
        max_poll_interval_seconds=settings.kafka_max_poll_interval_seconds,
    )
    analytics_sink = KafkaAnalyticsEventSink(
        producer, topic=settings.kafka_analytics_topic
    )
    llm_provider = InstrumentedLLMProvider(
        raw_llm_provider,
        sink=analytics_sink,
        provider_name=settings.llm_provider,
        default_model=settings.llm_default_model,
        input_cost_per_million_tokens=settings.analytics_input_cost_per_million_tokens,
        output_cost_per_million_tokens=settings.analytics_output_cost_per_million_tokens,
    )
    publisher = RunMessagePublisher(
        producer,
        requested_topic=settings.kafka_run_requested_topic,
        events_topic=settings.kafka_run_events_topic,
        dead_letter_topic=settings.kafka_dead_letter_topic,
    )
    registry = ToolRegistry(
        recorder=SqlAlchemyToolCallRecorder(database.session_factory),
        max_retries=settings.tools_max_retries,
        retry_base_delay_seconds=settings.tools_retry_base_delay_seconds,
        retry_jitter_ratio=settings.tools_retry_jitter_ratio,
        circuit_breaker_failure_threshold=settings.circuit_breaker_failure_threshold,
        circuit_breaker_reset_timeout_seconds=(
            settings.circuit_breaker_reset_timeout_seconds
        ),
        analytics_sink=analytics_sink,
    )
    readonly_sql_tool = build_execute_readonly_sql_tool(settings)
    register_builtin_tools(registry, readonly_sql_tool=readonly_sql_tool)
    search_service = KnowledgeSearchService(
        knowledge_bases=SqlAlchemyKnowledgeBaseLoader(database.session_factory),
        embedding_provider=embedding_provider,
        vector_store=vector_store,
    )
    registry.register(SearchKnowledgeTool(search_service))
    workflow = WorkflowExecutionService(
        llm_provider=llm_provider,
        persistence=SqlAlchemyWorkflowPersistence(database.session_factory),
        tool_registry=registry,
        max_tool_calls=settings.workflow_max_tool_calls,
        tool_result_max_chars=settings.workflow_tool_result_max_chars,
        node_timeout_seconds=settings.workflow_node_timeout_seconds,
        node_max_retries=settings.workflow_node_max_retries,
        node_retry_base_delay_seconds=(settings.workflow_node_retry_base_delay_seconds),
        node_retry_max_delay_seconds=settings.workflow_node_retry_max_delay_seconds,
        node_retry_jitter_ratio=settings.workflow_node_retry_jitter_ratio,
        token_budget=settings.workflow_token_budget,
        circuit_breaker_failure_threshold=settings.circuit_breaker_failure_threshold,
        circuit_breaker_reset_timeout_seconds=(
            settings.circuit_breaker_reset_timeout_seconds
        ),
    )
    worker = RunWorker(
        consumer=consumer,
        publisher=publisher,
        runs=SqlAlchemyRunLoader(database.session_factory),
        workflow=workflow,
        coordination=coordination,
        lock_ttl_seconds=settings.redis_run_lock_ttl_seconds,
        heartbeat_seconds=settings.redis_lock_heartbeat_seconds,
        idempotency_ttl_seconds=settings.redis_idempotency_ttl_seconds,
        recovery=StuckRunRecoveryService(
            database.session_factory,
            threshold_seconds=settings.stuck_run_threshold_seconds,
            batch_size=settings.stuck_run_batch_size,
        ),
        recovery_interval_seconds=settings.stuck_run_scan_interval_seconds,
        shutdown_grace_seconds=settings.worker_shutdown_grace_seconds,
    )

    try:
        await producer.start()
        await consumer.start()
        try:
            await worker.run(stop_event)
        finally:
            await consumer.stop()
    finally:
        try:
            await producer.stop()
        finally:
            try:
                await llm_provider.close()
            finally:
                try:
                    await embedding_provider.close()
                finally:
                    try:
                        await vector_store.close()
                    finally:
                        try:
                            await coordination.close()
                        finally:
                            try:
                                await readonly_sql_tool.close()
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
    await run_worker(get_settings(), stop_event)


def main() -> None:
    asyncio.run(_main())


if __name__ == "__main__":
    main()
