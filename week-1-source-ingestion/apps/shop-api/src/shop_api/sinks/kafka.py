import json
import logging
from typing import Any

from confluent_kafka import KafkaError, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext, StringSerializer

from shop_api.sinks.base import Keyed

log = logging.getLogger(__name__)


class KafkaSink:
    def __init__(self, bootstrap: str, registry_url: str, topic: str, dlq_topic: str, schema: str) -> None:
        self.topic = topic
        self.dlq_topic = dlq_topic
        self._key = StringSerializer("utf_8")
        self._value = AvroSerializer(
            SchemaRegistryClient({"url": registry_url}),
            schema,
            conf={"auto.register.schemas": False, "normalize.schemas": True},
        )
        self._producer = Producer(
            {
                "bootstrap.servers": bootstrap,
                "enable.idempotence": True,
                "acks": "all",
                "linger.ms": 20,
                "compression.type": "zstd",
                "client.id": "shop-api",
            }
        )

    def _on_delivery(self, err: KafkaError | None, msg: Message) -> None:
        if err is not None:
            log.error("delivery failed topic=%s key=%s err=%s", msg.topic(), msg.key(), err)

    def _serialize(self, record: dict[str, Any]) -> tuple[str, bytes]:
        try:
            return self.topic, self._value(record, SerializationContext(self.topic, MessageField.VALUE))
        except Exception as exc:
            log.warning("serialization failed, routing to DLQ: %s", exc)
            return self.dlq_topic, json.dumps({"error": str(exc), "record": record}, default=str).encode()

    def send_batch(self, items: list[Keyed]) -> None:
        for key, record in items:
            topic, value = self._serialize(record)
            self._producer.produce(topic, key=self._key(key), value=value, on_delivery=self._on_delivery)
        self._producer.poll(0)

    def close(self) -> None:
        self._producer.flush(10)
