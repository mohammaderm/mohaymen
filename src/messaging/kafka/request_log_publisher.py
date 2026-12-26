import json
import logging
from dataclasses import asdict

from aiokafka import AIOKafkaProducer
from aiokafka.admin import AIOKafkaAdminClient, NewTopic
from aiokafka.errors import TopicAlreadyExistsError

from src.messaging.request_log_publisher import RequestLogEvent

logger = logging.getLogger(__name__)
REQUEST_LOG_TOPIC = "http-request-logs"


def _check_kafka_delivery(future) -> None:
    try:
        future.result()
    except Exception:
        logger.exception("Could not deliver request log to Kafka")


class KafkaRequestLogPublisher:
    def __init__(
        self,
        bootstrap_servers: str,
        topic: str = REQUEST_LOG_TOPIC,
    ) -> None:
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._producer: AIOKafkaProducer | None = None

    async def start(self) -> None:
        await self._ensure_topic()
        producer = AIOKafkaProducer(
            bootstrap_servers=self._bootstrap_servers,
            value_serializer=lambda event: json.dumps(
                event,
                ensure_ascii=False,
            ).encode("utf-8"),
        )
        await producer.start()
        self._producer = producer

    async def stop(self) -> None:
        if self._producer is not None:
            producer = self._producer
            self._producer = None
            await producer.stop()

    async def publish(self, event: RequestLogEvent) -> None:
        if self._producer is None:
            logger.error("Kafka publisher is not started; dropping request log")
            return

        try:
            delivery = await self._producer.send(
                self._topic,
                value=asdict(event),
            )
            delivery.add_done_callback(_check_kafka_delivery)
        except Exception:
            logger.exception("Could not queue request log for Kafka")

    async def _ensure_topic(self) -> None:
        admin_client = AIOKafkaAdminClient(
            bootstrap_servers=self._bootstrap_servers,
        )
        admin_started = False
        try:
            await admin_client.start()
            admin_started = True
            try:
                await admin_client.create_topics(
                    [
                        NewTopic(
                            name=self._topic,
                            num_partitions=1,
                            replication_factor=1,
                        )
                    ]
                )
            except TopicAlreadyExistsError:
                pass
        finally:
            if admin_started:
                await admin_client.close()
