"""南向协议网关基础抽象。

对应《05-详细设计》§1.2 driver-framework、§4.4 MQTT Topic 与《04》§3.6 协议接入矩阵。
网关只负责协议连接、报文编解码与设备/点位映射，不承载业务语义；上行统一写入
Kafka ``iov.raw``，由 stream-normalizer 完成映射归一。
"""

from __future__ import annotations

import asyncio
import base64
import binascii
import logging
from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import StrEnum
from typing import Any
from uuid import UUID

from iov_sdk.kernel import iso, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode


class Protocol(StrEnum):
    """平台内置协议网关类型。"""

    MQTT = "MQTT"
    HTTP = "HTTP"
    TCP = "TCP"
    SIP = "SIP"
    MODBUS = "MODBUS"
    OPC_UA = "OPC_UA"


_PROTOCOL_ALIASES = {
    "GB28181": Protocol.SIP,
    "GB/T28181": Protocol.SIP,
    "GB/T_28181": Protocol.SIP,
    "SIP_GB28181": Protocol.SIP,
    "OPCUA": Protocol.OPC_UA,
    "OPC_UA": Protocol.OPC_UA,
    "OPC-UA": Protocol.OPC_UA,
    "MODBUS_TCP": Protocol.MODBUS,
    "MODBUSTCP": Protocol.MODBUS,
    "PRIVATE_TCP": Protocol.TCP,
    "PRIVATETCP": Protocol.TCP,
}


def parse_protocol(value: str) -> Protocol:
    raw = str(value or "").strip()
    normalized = raw.upper().replace(" ", "").replace("-", "_")
    if normalized in _PROTOCOL_ALIASES:
        return _PROTOCOL_ALIASES[normalized]
    try:
        return Protocol(normalized)
    except ValueError as exc:
        raise AppError(
            ErrorCode.GW_PROTOCOL_UNSUPPORTED,
            "不支持的网关协议",
            details={"protocol": raw, "supported": [item.value for item in Protocol]},
        ) from exc


class ConnectionState(StrEnum):
    DISCONNECTED = "DISCONNECTED"
    CONNECTING = "CONNECTING"
    CONNECTED = "CONNECTED"
    DEGRADED = "DEGRADED"
    FAILED = "FAILED"
    STOPPED = "STOPPED"


@dataclass
class GatewayConfig:
    """单个网关实例的运行时配置。"""

    gateway_id: UUID
    tenant_id: UUID
    name: str
    protocol: Protocol
    config: dict[str, Any] = field(default_factory=dict)
    description: str = ""

    def get(self, key: str, default: Any = None) -> Any:
        return self.config.get(key, default)

    @property
    def simulate(self) -> bool:
        return bool(self.config.get("simulate", False))

    @property
    def host(self) -> str:
        return str(self.config.get("host") or "127.0.0.1")

    @property
    def port(self) -> int:
        return int(self.config.get("port") or 0)

    @property
    def poll_interval_s(self) -> float:
        return float(self.config.get("pollIntervalS") or self.config.get("poll_interval_s") or 5.0)

    @property
    def timeout_s(self) -> float:
        return float(self.config.get("timeoutS") or self.config.get("timeout_s") or 5.0)


@dataclass
class UplinkMessage:
    """协议解码后的上行消息；payload 为待映射的原始键值。"""

    payload: dict[str, Any]
    device_key: str | None = None
    event_type: str = "telemetry"
    event_key: str = "gateway.telemetry"
    level: str = "info"
    device_ts: datetime | None = None
    raw_code: str = ""
    raw_ref: str = ""
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass
class DownlinkCommand:
    """协议编码前的下行指令。"""

    service: str
    params: dict[str, Any] = field(default_factory=dict)
    device_key: str | None = None
    command_id: str | None = None
    timeout_ms: int = 5000


@dataclass
class GatewayHealth:
    state: ConnectionState
    connections: int = 0
    last_error: str | None = None
    started_at: datetime | None = None
    stats: dict[str, Any] = field(default_factory=dict)


UplinkHandler = Callable[[UplinkMessage], Awaitable[None]]


class ProtocolGateway(ABC):
    """协议网关生命周期与编解码合约。

    ``start``/``stop`` 管理连接生命周期；``decode_uplink``/``encode_downlink``
    必须是无副作用、可单元测试的纯编解码入口，供模拟与联调使用。
    """

    protocol: Protocol

    def __init__(
        self,
        config: GatewayConfig,
        mapper: Any,
        on_uplink: UplinkHandler,
        logger: logging.Logger | None = None,
    ) -> None:
        self.config = config
        self.mapper = mapper
        self._on_uplink = on_uplink
        self._logger = logger or logging.getLogger(f"iov.gateway.{config.protocol.value.lower()}")
        self._state = ConnectionState.DISCONNECTED
        self._last_error: str | None = None
        self._started_at: datetime | None = None
        self._lock = asyncio.Lock()
        self._connections: dict[str, dict[str, Any]] = {}
        self._stats: dict[str, Any] = {"uplink": 0, "downlink": 0, "errors": 0}

    # ------------------------------------------------------------- lifecycle
    async def start(self) -> None:
        async with self._lock:
            if self._state in (ConnectionState.CONNECTED, ConnectionState.CONNECTING):
                raise AppError(
                    ErrorCode.GW_ALREADY_RUNNING,
                    "网关已启动",
                    details={"gatewayId": str(self.config.gateway_id)},
                )
            self._state = ConnectionState.CONNECTING
            self._last_error = None
            try:
                if not self.config.simulate:
                    await self._start()
                self._state = ConnectionState.CONNECTED
                self._started_at = utcnow()
                self._logger.info(
                    "网关启动 protocol=%s gateway=%s simulate=%s",
                    self.protocol.value,
                    self.config.gateway_id,
                    self.config.simulate,
                )
            except AppError:
                self._state = ConnectionState.FAILED
                raise
            except Exception as exc:  # noqa: BLE001 - 连接失败统一转网关错误码
                self._state = ConnectionState.FAILED
                self._last_error = str(exc)
                self._stats["errors"] += 1
                raise AppError(
                    ErrorCode.GW_CONNECTION_FAILED,
                    "网关连接失败",
                    details={"gatewayId": str(self.config.gateway_id), "reason": str(exc)},
                ) from exc

    async def stop(self) -> None:
        async with self._lock:
            if self._state == ConnectionState.STOPPED:
                return
            try:
                await self._stop()
            except Exception as exc:  # noqa: BLE001 - 停止失败不阻断状态收敛
                self._logger.warning("网关停止异常 gateway=%s: %s", self.config.gateway_id, exc)
            finally:
                self._state = ConnectionState.STOPPED
                self._connections.clear()

    async def _start(self) -> None:
        """子类实现真实的连接/监听；模拟模式不会调用。"""
        return None

    async def _stop(self) -> None:
        """子类实现连接/监听释放。"""
        return None

    # --------------------------------------------------------------- codec
    @abstractmethod
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        """将协议帧解码为上行消息（尚未执行点位映射）。"""

    @abstractmethod
    async def encode_downlink(self, command: DownlinkCommand) -> Any:
        """将下行指令编码为协议帧。"""

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        """发送下行帧；默认仅编码（模拟模式/客户端协议由子类覆盖）。"""
        encoded = await self.encode_downlink(command)
        self._stats["downlink"] += 1
        sent = self._state == ConnectionState.CONNECTED and not self.config.simulate
        return {"encoded": encoded, "sent": sent}

    # --------------------------------------------------------------- health
    async def health(self) -> GatewayHealth:
        return GatewayHealth(
            state=self._state,
            connections=len(self._connections),
            last_error=self._last_error,
            started_at=self._started_at,
            stats=dict(self._stats),
        )

    def _record_connection(
        self,
        device_key: str,
        *,
        remote_addr: str = "",
        session_id: str = "",
        state: str = "CONNECTED",
        extra: dict[str, Any] | None = None,
    ) -> None:
        record = self._connections.get(device_key) or {}
        record.update(
            {
                "deviceKey": device_key,
                "remoteAddr": remote_addr or record.get("remoteAddr", ""),
                "sessionId": session_id or record.get("sessionId", ""),
                "state": state,
                "lastSeenAt": utcnow(),
            }
        )
        if extra:
            record.update(extra)
        record.setdefault("connectedAt", utcnow())
        self._connections[device_key] = record

    def _drop_connection(self, device_key: str) -> None:
        self._connections.pop(device_key, None)

    def connections(self) -> list[dict[str, Any]]:
        return list(self._connections.values())

    async def _emit(self, message: UplinkMessage) -> None:
        await self._on_uplink(message)


# ---------------------------------------------------------------------------
# 通用编解码工具
# ---------------------------------------------------------------------------


def frame_to_bytes(frame: Any, encoding: str = "") -> bytes:
    """将 API 传入的帧统一转为 bytes；支持 base64 / utf-8 / 原始字节。"""
    if isinstance(frame, bytes):
        return frame
    if isinstance(frame, bytearray):
        return bytes(frame)
    if isinstance(frame, dict):
        import json

        return json.dumps(frame, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    text = "" if frame is None else str(frame)
    if encoding == "base64":
        try:
            return base64.b64decode(text, validate=True)
        except (binascii.Error, ValueError) as exc:
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "base64 帧解码失败",
                details={"encoding": "base64"},
            ) from exc
    return text.encode("utf-8")


def bytes_to_frame(data: bytes) -> dict[str, Any]:
    """二进制帧在 JSON API 中的统一表示。"""
    return {"encoding": "base64", "data": base64.b64encode(data).decode("ascii")}


def parse_json_frame(frame: Any) -> Any:
    """解析 JSON 帧，兼容 dict / str / bytes。"""
    import json

    if isinstance(frame, (dict, list)):
        return frame
    raw = frame_to_bytes(frame)
    try:
        return json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(
            ErrorCode.GW_DECODE_FAILED,
            "JSON 帧解析失败",
            details={"reason": str(exc)},
        ) from exc


def jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [jsonable(item) for item in value]
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, UUID):
        return str(value)
    return value
