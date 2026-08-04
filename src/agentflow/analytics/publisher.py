import logging

from agentflow.analytics.events import AnalyticsEvent
from agentflow.messaging.ports import MessageProducer

logger = logging.getLogger(__name__)


class KafkaAnalyticsEventSink:
    def __init__(self, producer: MessageProducer, *, topic: str) -> None:
        self._producer = producer
        self._topic = topic

    async def publish(self, event: AnalyticsEvent) -> None:
        try:
            await self._producer.publish(
                self._topic,
                key=str(event.event_id).encode(),
                value=event.model_dump_json().encode(),
            )
        except Exception:
            logger.exception(
                "Analytics event publication failed",
                extra={"analytics_event_id": str(event.event_id)},
            )
