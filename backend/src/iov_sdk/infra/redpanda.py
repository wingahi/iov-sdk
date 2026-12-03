"""Redpanda（Kafka 兼容）生产者/消费者封装。

Topic 语义对应《05》§2.1/§2.2：raw → normalizer → std/alarm → CH Sink；cmd 独立通道。
"""

from __future__ import annotations

import json
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from aiokafka.errors import KafkaError

from iov_sdk.kernel.errors import DependencyUnavailable
from iov_sdk.settings import Settings

RAW_TOPIC = "iov.raw"
STD_TOPIC = "iov.std"
ALARM_TOPIC = "iov.alarm"
CMD_TOPIC = "iov.cmd"
DLQ_TOPIC = "iov.dlq"
AUDIT_TOPIC = "iov.audit"


class RedpandaProducer:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._producer: AIOKafkaProducer | None = None

    @property
    def producer(self) -> AIOKafkaProducer:
        if self._producer is None:
            raise DependencyUnavailable("redpanda", "producer not initialized")
        return self._producer

    async def start(self) -> None:
        if self._producer is not None:
            return
        if not self._settings.kafka_brokers:
            raise DependencyUnavailable("redpanda", "IOV_KAFKA_BROKERS 未配置")
        producer = AIOKafkaProducer(
            bootstrap_servers=self._settings.kafka_brokers.split(","),
            client_id=self._settings.kafka_client_id,
            acks="all",
            enable_idempotence=True,
            compression_type="gzip",
            linger_ms=5,
        )
        try:
            await producer.start()
        except (KafkaError, OSError) as exc:
            raise DependencyUnavailable("redpanda", str(exc)) from exc
        self._producer = producer

    async def stop(self) -> None:
        if self._producer is not None:
            await self._producer.stop()
            self._producer = None

    async def publish(
        self,
        topic: str,
        value: dict[str, Any],
        *,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        payload = json.dumps(value, ensure_ascii=False, default=str).encode("utf-8")
        encoded_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
        try:
            await self.producer.send_and_wait(
                topic,
                value=payload,
                key=key.encode("utf-8") if key else None,
                headers=encoded_headers,
            )
        except (KafkaError, OSError) as exc:
            raise DependencyUnavailable("redpanda", str(exc)) from exc

    async def publish_raw(
        self,
        topic: str,
        payload: bytes,
        *,
        key: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        encoded_headers = [(k, v.encode("utf-8")) for k, v in (headers or {}).items()]
        try:
            await self.producer.send_and_wait(
                topic,
                value=payload,
                key=key.encode("utf-8") if key else None,
                headers=encoded_headers,
            )
        except (KafkaError, OSError) as exc:
            raise DependencyUnavailable("redpanda", str(exc)) from exc


def build_consumer(settings: Settings, topic: str, group_id: str) -> AIOKafkaConsumer:
    if not settings.kafka_brokers:
        raise DependencyUnavailable("redpanda", "IOV_KAFKA_BROKERS 未配置")
    return AIOKafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_brokers.split(","),
        group_id=group_id,
        client_id=settings.kafka_client_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        max_poll_records=500,
    )
