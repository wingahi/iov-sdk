"""MQTT 直连接入桥接：订阅 EMQX 设备上行主题，归一后写 iov.raw。

设备到平台的身份校验由 EMQX 的 HTTP 鉴权钩子完成（见 ``api/routers/ingest.py``）；
本桥接只订阅内部主题，按 tenant/deviceType/deviceId 再校验一次设备档案，
并把报文交给统一的 ``DeviceIngestService``，确保与 HTTP 入口同一条后续链路。
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

import paho.mqtt.client as mqtt
from pydantic import ValidationError

from iov_sdk.contracts.ingest import IngestMessage
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.ingest.service import DeviceIngestService, parse_mqtt_topic
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.ingest.mqtt")


class MqttIngestBridge:
    def __init__(self, service: DeviceIngestService, settings: Settings) -> None:
        self._service = service
        self._settings = settings
        self._client: mqtt.Client | None = None
        self._queue: asyncio.Queue[tuple[str, bytes]] | None = None
        self._worker: asyncio.Task[Any] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._connected = False
        self._dropped = 0

    @property
    def connected(self) -> bool:
        return self._connected

    @property
    def dropped(self) -> int:
        return self._dropped

    async def start(self) -> None:
        if not self._settings.mqtt_enabled:
            return
        self._loop = asyncio.get_running_loop()
        self._queue = asyncio.Queue(maxsize=self._settings.ingest_mqtt_queue_size)
        self._worker = asyncio.create_task(self._consume(), name="mqtt-ingest")
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=self._settings.mqtt_client_id,
            protocol=mqtt.MQTTv311,
        )
        client.username_pw_set(
            self._settings.mqtt_bridge_username, self._settings.mqtt_bridge_password
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.reconnect_delay_set(min_delay=1, max_delay=30)
        self._client = client
        try:
            client.connect_async(
                self._settings.mqtt_host, self._settings.mqtt_port, keepalive=30
            )
            client.loop_start()
        except (OSError, ValueError):
            logger.exception("MQTT 桥接启动失败，将按重连策略继续尝试")
        logger.info(
            "MQTT 桥接已启动 host=%s port=%s prefix=%s",
            self._settings.mqtt_host,
            self._settings.mqtt_port,
            self._settings.mqtt_topic_prefix,
        )

    async def stop(self) -> None:
        client = self._client
        self._client = None
        self._connected = False
        if client is not None:
            try:
                client.disconnect()
            finally:
                client.loop_stop()
        if self._worker is not None:
            self._worker.cancel()
            try:
                await self._worker
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._worker = None

    # ------------------------------------------------------------- callbacks
    def _on_connect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.ConnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        if reason_code.is_failure:
            self._connected = False
            logger.warning("MQTT 桥接连接被拒绝: %s", reason_code)
            return
        self._connected = True
        prefix = self._settings.mqtt_topic_prefix
        topics = [
            (f"{prefix}/+/+/+/up", self._settings.mqtt_qos),
            (f"{prefix}/+/+/+/event", self._settings.mqtt_qos),
        ]
        result, _ = client.subscribe(topics)
        logger.info("MQTT 桥接已订阅 %s qos=%s result=%s", prefix, self._settings.mqtt_qos, result)

    def _on_disconnect(
        self,
        client: mqtt.Client,
        userdata: Any,
        flags: mqtt.DisconnectFlags,
        reason_code: mqtt.ReasonCode,
        properties: mqtt.Properties | None = None,
    ) -> None:
        self._connected = False
        logger.warning("MQTT 桥接连接断开: %s", reason_code)

    def _on_message(
        self, client: mqtt.Client, userdata: Any, message: mqtt.MQTTMessage
    ) -> None:
        loop = self._loop
        if loop is None:
            return
        try:
            loop.call_soon_threadsafe(self._enqueue, message.topic, bytes(message.payload))
        except RuntimeError:
            return

    def _enqueue(self, topic: str, payload: bytes) -> None:
        if self._queue is None:
            return
        try:
            self._queue.put_nowait((topic, payload))
        except asyncio.QueueFull:
            self._dropped += 1
            if self._dropped % 100 == 1:
                logger.warning("MQTT 接入队列已满，已丢弃 %s 条消息", self._dropped)

    # ---------------------------------------------------------------- worker
    async def _consume(self) -> None:
        assert self._queue is not None
        while True:
            topic, payload = await self._queue.get()
            try:
                await self._handle(topic, payload)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - 单条消息失败不阻断桥接
                logger.exception("MQTT 接入消息处理异常 topic=%s", topic)
            finally:
                self._queue.task_done()

    async def _handle(self, topic: str, payload: bytes) -> None:
        parsed = parse_mqtt_topic(topic, self._settings.mqtt_topic_prefix)
        if parsed is None:
            self._service.record_mqtt_error(ErrorCode.EVT_SCHEMA_INVALID.value)
            return
        tenant_id, device_type, device_id, kind = parsed
        try:
            principal = await self._service.principal_for_topic(
                tenant_id, device_type, device_id
            )
            data = json.loads(payload.decode("utf-8"))
            messages = _parse_messages(data)
            await self._service.accept_mqtt(principal, messages, topic_kind=kind)
        except AppError as exc:
            self._service.record_mqtt_error(exc.code)
        except (json.JSONDecodeError, UnicodeDecodeError, ValidationError, ValueError):
            self._service.record_mqtt_error(ErrorCode.EVT_SCHEMA_INVALID.value)


def _parse_messages(data: Any) -> list[IngestMessage]:
    if not isinstance(data, dict):
        raise ValueError("MQTT 报文必须是 JSON 对象")
    if "messages" in data:
        items = data["messages"]
        if not isinstance(items, list) or not items:
            raise ValueError("messages 必须是非空数组")
        return [IngestMessage.model_validate(item) for item in items]
    return [IngestMessage.model_validate(data)]


__all__ = ["MqttIngestBridge"]
