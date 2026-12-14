"""MQTT 协议网关：桥接外部 Broker，按《05》§4.4 Topic 约定收发。"""

from __future__ import annotations

import asyncio
import json
import logging
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    parse_json_frame,
)

_UP_ACTIONS = {"up", "event", "cmd_reply"}


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


class MqttGateway(ProtocolGateway):
    """MQTT 客户端网关；平台不内置 Broker，连接租户既有 Broker。"""

    protocol = Protocol.MQTT

    def __init__(self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None) -> None:
        super().__init__(config, mapper, on_uplink, logger)
        self._client: Any = None
        self._connected = asyncio.Event()
        self._loop: asyncio.AbstractEventLoop | None = None
        self._topic_prefix = str(config.get("topicPrefix") or config.get("topic_prefix") or "v1").strip("/")
        self._qos = int(config.get("qos", 1))
        self._username = config.get("username")
        self._password = config.get("password")

    # ------------------------------------------------------------- lifecycle
    async def _start(self) -> None:
        try:
            import paho.mqtt.client as mqtt
        except ImportError as exc:  # pragma: no cover - 依赖由部署镜像保证
            raise AppError(
                ErrorCode.GW_CONNECTION_FAILED,
                "paho-mqtt 未安装，无法启动 MQTT 网关",
            ) from exc

        self._loop = asyncio.get_running_loop()
        self._connected = asyncio.Event()
        api = getattr(mqtt, "CallbackAPIVersion", None)
        if api is not None:
            client = mqtt.Client(
                api.VERSION2,
                client_id=str(self.config.get("clientId") or f"iov-gw-{self.config.gateway_id}"),
                protocol=mqtt.MQTTv5,
            )
        else:  # pragma: no cover - 兼容旧版 paho
            client = mqtt.Client(client_id=str(self.config.get("clientId") or f"iov-gw-{self.config.gateway_id}"))
        if self._username:
            client.username_pw_set(str(self._username), str(self._password or ""))
        jitter = max(1, int(self.config.get("reconnectJitterS") or 5))
        client.reconnect_delay_set(min_delay=1, max_delay=jitter)
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        client.on_message = self._on_message
        client.connect_async(self.config.host, self.config.port or 1883, keepalive=60)
        client.loop_start()
        self._client = client
        try:
            await asyncio.wait_for(self._connected.wait(), timeout=self.config.timeout_s)
        except asyncio.TimeoutError as exc:
            client.loop_stop()
            self._client = None
            raise AppError(
                ErrorCode.GW_CONNECTION_FAILED,
                "MQTT Broker 连接超时",
                details={"host": self.config.host, "port": self.config.port or 1883},
            ) from exc

    async def _stop(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            try:
                client.disconnect()
            finally:
                client.loop_stop()
        self._connected.clear()

    def _on_connect(self, client: Any, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        ok = getattr(reason_code, "is_failure", False) is False
        code = int(getattr(reason_code, "value", reason_code) if not isinstance(reason_code, int) else reason_code)
        if not ok or code != 0:
            self._last_error = f"MQTT connect refused: {reason_code}"
            return
        tenant = str(self.config.tenant_id)
        patterns = [f"{self._topic_prefix}/{tenant}/+/+/{action}" for action in _UP_ACTIONS]
        for pattern in patterns:
            client.subscribe(pattern, qos=self._qos)
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._connected.set)

    def _on_disconnect(self, *args: Any) -> None:
        if self._loop is not None:
            self._loop.call_soon_threadsafe(self._connected.clear)

    def _on_message(self, client: Any, userdata: Any, message: Any) -> None:
        if self._loop is None:
            return
        topic = getattr(message, "topic", "")
        payload = getattr(message, "payload", b"")
        self._loop.call_soon_threadsafe(
            lambda: asyncio.ensure_future(self._handle_message(topic, payload))
        )

    async def _handle_message(self, topic: str, payload: bytes) -> None:
        try:
            message = await self.decode_uplink({"topic": topic, "payload": payload.decode("utf-8")})
            await self._emit(message)
        except AppError as exc:
            self._stats["errors"] += 1
            self._logger.warning("MQTT 上行解码失败 topic=%s code=%s: %s", topic, exc.code, exc.message)

    # --------------------------------------------------------------- codec
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        topic = ""
        if isinstance(frame, dict) and "topic" in frame:
            topic = str(frame.get("topic") or "")
            data = parse_json_frame(frame.get("payload", {}))
        else:
            data = parse_json_frame(frame)
        if isinstance(data, dict) and isinstance(data.get("payload"), dict):
            payload = data["payload"]
            device_key = data.get("deviceKey") or data.get("device_key")
            event_type = data.get("eventType")
            event_key = data.get("eventKey")
            level = data.get("level")
            device_ts = _parse_dt(data.get("deviceTs"))
            raw_code = data.get("rawCode")
        else:
            payload = data if isinstance(data, dict) else {"value": data}
            device_key = None
            event_type = None
            event_key = None
            level = None
            device_ts = None
            raw_code = None
        action = ""
        if topic:
            parts = topic.split("/")
            if len(parts) >= 5:
                device_key = device_key or parts[-2]
                action = parts[-1]
        event_type = event_type or {"event": "event", "cmd_reply": "command_reply"}.get(action, "telemetry")
        if not isinstance(payload, dict):
            payload = {"value": payload}
        return UplinkMessage(
            payload=payload,
            device_key=device_key,
            event_type=str(event_type),
            event_key=str(event_key or f"mqtt.{action or 'telemetry'}"),
            level=str(level or "info"),
            device_ts=device_ts,
            raw_code=str(raw_code or action or "MQTT"),
            metadata={"topic": topic},
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        if not command.device_key:
            raise AppError(ErrorCode.GW_ENCODE_FAILED, "MQTT 下行缺少 deviceKey")
        params = dict(command.params or {})
        device_type = str(params.pop("deviceType", None) or self.config.get("deviceType") or "device")
        topic = (
            f"{self._topic_prefix}/{self.config.tenant_id}/{device_type}/{command.device_key}/down"
        )
        payload = {
            "commandId": command.command_id,
            "service": command.service,
            "params": params,
            "timeoutMs": command.timeout_ms,
        }
        return {"topic": topic, "payload": payload, "qos": self._qos}

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        sent = False
        if self._client is not None and self._state.value == "CONNECTED":
            info = self._client.publish(
                encoded["topic"], json.dumps(encoded["payload"], ensure_ascii=False), qos=encoded["qos"]
            )
            sent = getattr(info, "rc", 1) == 0
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": sent}
