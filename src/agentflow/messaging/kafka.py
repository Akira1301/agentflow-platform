from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition

from agentflow.messaging.errors import MessagePublishError
from agentflow.messaging.ports import ConsumedMessage
from agentflow.observability.metrics import KAFKA_CONSUMER_LAG


class KafkaProducer:
    def __init__(
        self,
        *,
        bootstrap_servers: str,
        client_id: str,
        request_timeout_seconds: float,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._client_id = client_id
        self._request_timeout_seconds = request_timeout_seconds
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        if self._producer is not None:
            return
        self._producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            client_id=self._client_id,
            acks="all",
            enable_idempotence=True,
            request_timeout_ms=int(self._request_timeout_seconds * 1000),
        )
        try:
            await self._producer.start()
        except Exception:
            await self._producer.stop()
            self._producer = None
            raise

    async def stop(self) -> None:
        if self._producer is None:
            return
        try:
            await self._producer.stop()
        finally:
            self._producer = None

    async def publish(self, topic: str, *, key: bytes, value: bytes) -> None:
        if self._producer is None:
            raise MessagePublishError("Kafka producer is not started")
        try:
            await self._producer.send_and_wait(topic, key=key, value=value)
        except Exception as error:
            raise MessagePublishError(
                f"Could not publish message to {topic}"
            ) from error


class KafkaConsumer:
    def __init__(
        self,
        topic: str | tuple[str, ...],
        *,
        bootstrap_servers: str,
        client_id: str,
        group_id: str,
        max_poll_interval_seconds: int,
    ) -> None:
        self._topics = (topic,) if isinstance(topic, str) else topic
        self._bootstrap_servers = bootstrap_servers
        self._client_id = client_id
        self._group_id = group_id
        self._max_poll_interval_seconds = max_poll_interval_seconds
        self._consumer: AIOKafkaConsumer | None = None

    async def start(self) -> None:
        if self._consumer is not None:
            return
        self._consumer = AIOKafkaConsumer(
            *self._topics,
            bootstrap_servers=self._bootstrap_servers,
            client_id=self._client_id,
            group_id=self._group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            max_poll_interval_ms=self._max_poll_interval_seconds * 1000,
        )
        try:
            await self._consumer.start()
        except Exception:
            await self._consumer.stop()
            self._consumer = None
            raise

    async def stop(self) -> None:
        if self._consumer is None:
            return
        try:
            await self._consumer.stop()
        finally:
            self._consumer = None

    async def getone(self) -> ConsumedMessage:
        if self._consumer is None:
            raise RuntimeError("Kafka consumer is not started")
        record = await self._consumer.getone()
        partition = TopicPartition(record.topic, record.partition)
        highwater = self._consumer.highwater(partition)
        if highwater is not None:
            KAFKA_CONSUMER_LAG.labels(
                record.topic, self._group_id, str(record.partition)
            ).set(max(0, highwater - record.offset - 1))
        return ConsumedMessage(
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            key=record.key,
            value=record.value,
        )

    async def commit(self, message: ConsumedMessage) -> None:
        if self._consumer is None:
            raise RuntimeError("Kafka consumer is not started")
        partition = TopicPartition(message.topic, message.partition)
        await self._consumer.commit({partition: message.offset + 1})

    async def rewind(self, message: ConsumedMessage) -> None:
        if self._consumer is None:
            raise RuntimeError("Kafka consumer is not started")
        partition = TopicPartition(message.topic, message.partition)
        self._consumer.seek(partition, message.offset)
