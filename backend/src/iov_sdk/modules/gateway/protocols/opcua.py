"""OPC UA 二进制协议网关（SecurityPolicy None 子集）。

实现 HEL/ACK、OpenSecureChannel、Read/Write 的二进制编解码与轮询客户端，
覆盖楼宇/病房/工业设备常见的只读节点采集与点位下写。完整安全策略、订阅、
浏览与历史访问由后续专项扩展。
"""

from __future__ import annotations

import asyncio
import base64
import logging
import struct
import uuid
from datetime import UTC, datetime, timedelta
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    ConnectionState,
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    bytes_to_frame,
)

_EPOCH_1601 = datetime(1601, 1, 1, tzinfo=UTC)
_SECURITY_POLICY_NONE = "http://opcfoundation.org/UA/SecurityPolicy#None"

_TYPE_OPEN_SECURE_CHANNEL_REQUEST = "i=446"
_TYPE_READ_REQUEST = "i=631"
_TYPE_READ_RESPONSE = "i=634"
_TYPE_WRITE_REQUEST = "i=673"
_TYPE_WRITE_RESPONSE = "i=676"
_TYPE_SERVICE_FAULT = "i=397"

_BUILTIN_NAMES = {
    1: "Boolean",
    2: "SByte",
    3: "Byte",
    4: "Int16",
    5: "UInt16",
    6: "Int32",
    7: "UInt32",
    8: "Int64",
    9: "UInt64",
    10: "Float",
    11: "Double",
    12: "String",
    13: "DateTime",
    14: "Guid",
    15: "ByteString",
    16: "XmlElement",
    17: "NodeId",
    18: "ExpandedNodeId",
    19: "StatusCode",
    20: "QualifiedName",
    21: "LocalizedText",
    22: "ExtensionObject",
    23: "DataValue",
    24: "Variant",
    25: "DiagnosticInfo",
}


# ---------------------------------------------------------------------------
# 基础二进制编解码
# ---------------------------------------------------------------------------


def _ticks(dt: datetime) -> int:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return int((dt - _EPOCH_1601).total_seconds() * 10_000_000)


def _from_ticks(value: int) -> str:
    return (_EPOCH_1601 + timedelta(microseconds=value // 10)).isoformat().replace("+00:00", "Z")


def _string(value: str | None) -> bytes:
    if value is None:
        return struct.pack("<i", -1)
    encoded = value.encode("utf-8")
    return struct.pack("<i", len(encoded)) + encoded


def _bytestring(value: bytes | None) -> bytes:
    if value is None:
        return struct.pack("<i", -1)
    return struct.pack("<i", len(value)) + value


def parse_node_id(node: str) -> tuple[int, str, Any]:
    text = str(node or "").strip()
    namespace = 0
    rest = text
    if text.startswith("ns="):
        ns_text, _, rest = text.partition(";")
        namespace = int(ns_text[3:])
    if rest.startswith("i="):
        return namespace, "i", int(rest[2:])
    if rest.startswith("s="):
        return namespace, "s", rest[2:]
    if rest.startswith("g="):
        return namespace, "g", rest[2:]
    if rest.startswith("b="):
        return namespace, "b", rest[2:]
    if text.isdigit():
        return 0, "i", int(text)
    return namespace, "s", rest


def encode_node_id(node: str) -> bytes:
    namespace, kind, value = parse_node_id(node)
    if kind == "i":
        identifier = int(value)
        if namespace == 0 and identifier <= 0xFF:
            return struct.pack("<BB", 0x00, identifier)
        if namespace <= 0xFF and identifier <= 0xFFFF:
            return struct.pack("<BBH", 0x01, namespace, identifier)
        if namespace <= 0xFFFF and identifier <= 0xFFFFFFFF:
            return struct.pack("<BHI", 0x02, namespace, identifier)
        return struct.pack("<BH", 0x03, namespace) + _string(str(identifier))
    if kind == "g":
        return struct.pack("<BH", 0x04, namespace) + uuid.UUID(value).bytes_le
    if kind == "b":
        return struct.pack("<BH", 0x05, namespace) + _bytestring(base64.b64decode(value))
    return struct.pack("<BH", 0x03, namespace) + _string(str(value))


def _node_id_text(namespace: int, kind: str, value: Any) -> str:
    prefix = f"ns={namespace};" if namespace else ""
    return f"{prefix}{kind}={value}"


class _Reader:
    def __init__(self, data: bytes) -> None:
        self.data = data
        self.pos = 0

    def take(self, size: int) -> bytes:
        if self.pos + size > len(self.data):
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "OPC UA 响应截断",
                details={"offset": self.pos, "need": size, "available": len(self.data) - self.pos},
            )
        chunk = self.data[self.pos : self.pos + size]
        self.pos += size
        return chunk

    def u8(self) -> int:
        return self.take(1)[0]

    def i8(self) -> int:
        return struct.unpack("<b", self.take(1))[0]

    def u16(self) -> int:
        return struct.unpack("<H", self.take(2))[0]

    def i16(self) -> int:
        return struct.unpack("<h", self.take(2))[0]

    def u32(self) -> int:
        return struct.unpack("<I", self.take(4))[0]

    def i32(self) -> int:
        return struct.unpack("<i", self.take(4))[0]

    def u64(self) -> int:
        return struct.unpack("<Q", self.take(8))[0]

    def i64(self) -> int:
        return struct.unpack("<q", self.take(8))[0]

    def f32(self) -> float:
        return struct.unpack("<f", self.take(4))[0]

    def f64(self) -> float:
        return struct.unpack("<d", self.take(8))[0]

    def string(self) -> str | None:
        length = self.i32()
        if length < 0:
            return None
        return self.take(length).decode("utf-8", errors="replace")

    def bytestring(self) -> bytes | None:
        length = self.i32()
        if length < 0:
            return None
        return self.take(length)

    def node_id(self) -> str:
        encoding = self.u8()
        if encoding == 0x00:
            return _node_id_text(0, "i", self.u8())
        if encoding == 0x01:
            namespace = self.u8()
            return _node_id_text(namespace, "i", self.u16())
        if encoding == 0x02:
            namespace = self.u16()
            return _node_id_text(namespace, "i", self.u32())
        if encoding == 0x03:
            namespace = self.u16()
            return _node_id_text(namespace, "s", self.string() or "")
        if encoding == 0x04:
            namespace = self.u16()
            value = uuid.UUID(bytes_le=self.take(16))
            return _node_id_text(namespace, "g", value)
        if encoding == 0x05:
            namespace = self.u16()
            value = self.bytestring() or b""
            return _node_id_text(namespace, "b", base64.b64encode(value).decode("ascii"))
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA NodeId 编码非法", details={"encoding": encoding})

    def extension_object(self) -> None:
        self.node_id()
        encoding = self.u8()
        if encoding == 0x01:
            length = self.i32()
            if length > 0:
                self.take(length)
        elif encoding == 0x02:
            self.string()

    def diagnostic_info(self) -> None:
        mask = self.u8()
        if mask & 0x01:
            self.i32()
        if mask & 0x02:
            self.i32()
        if mask & 0x04:
            self.i32()
        if mask & 0x08:
            self.i32()
        if mask & 0x10:
            self.string()
        if mask & 0x20:
            self.u32()
        if mask & 0x40:
            self.diagnostic_info()


def _request_header(handle: int = 1, timeout_ms: int = 10000) -> bytes:
    return (
        encode_node_id("i=0")
        + struct.pack("<q", _ticks(datetime.now(UTC)))
        + struct.pack("<I", handle)
        + struct.pack("<I", 0)
        + _string(None)
        + struct.pack("<I", timeout_ms)
        + encode_node_id("i=0")
        + b"\x00"
    )


def build_hello(endpoint_url: str, buffer_size: int = 65536) -> bytes:
    fields = (
        struct.pack("<IIIII", 0, buffer_size, buffer_size, 0, 0)
        + _string(endpoint_url)
    )
    return b"HEL" + b"F" + struct.pack("<I", 8 + len(fields)) + fields


def parse_ack(data: bytes) -> dict[str, Any]:
    if len(data) < 8 or data[:3] != b"ACK":
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA ACK 非法")
    size = struct.unpack("<I", data[4:8])[0]
    reader = _Reader(data[8:size])
    return {
        "protocolVersion": reader.u32(),
        "receiveBufferSize": reader.u32(),
        "sendBufferSize": reader.u32(),
        "maxMessageSize": reader.u32(),
        "maxChunkCount": reader.u32(),
    }


def build_open_secure_channel(channel_id: int = 0, sequence: int = 1, request_id: int = 1) -> bytes:
    body = (
        encode_node_id(_TYPE_OPEN_SECURE_CHANNEL_REQUEST)
        + _request_header(1, 10000)
        + struct.pack("<III", 0, 0, 1)
        + _bytestring(None)
        + struct.pack("<I", 3_600_000)
    )
    asymmetric = (
        _string(_SECURITY_POLICY_NONE)
        + _bytestring(None)
        + _bytestring(None)
        + struct.pack("<II", sequence, request_id)
    )
    payload = asymmetric + body
    return b"OPN" + b"F" + struct.pack("<II", 12 + len(payload), channel_id) + payload


def parse_open_secure_channel(data: bytes) -> dict[str, Any]:
    if len(data) < 12 or data[:3] != b"OPN":
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA OPN 响应非法")
    channel_id = struct.unpack("<I", data[8:12])[0]
    reader = _Reader(data[12:])
    reader.string()
    reader.bytestring()
    reader.bytestring()
    reader.u32()
    reader.u32()
    node_type = reader.node_id()
    _read_response_header(reader)
    protocol_version = reader.u32()
    token_channel_id = reader.u32()
    token_id = reader.u32()
    reader.i64()
    reader.u32()
    reader.bytestring()
    if node_type == _TYPE_SERVICE_FAULT:
        raise AppError(ErrorCode.GW_CONNECTION_FAILED, "OPC UA 打开安全通道返回 ServiceFault")
    return {
        "channelId": channel_id or token_channel_id,
        "tokenId": token_id,
        "protocolVersion": protocol_version,
    }


def _read_response_header(reader: _Reader) -> tuple[int, int]:
    reader.i64()
    handle = reader.u32()
    result = reader.u32()
    mask = reader.u8()
    if mask & 0x01:
        reader.diagnostic_info()
    count = reader.i32()
    if count > 0:
        for _ in range(count):
            reader.string()
    reader.extension_object()
    return handle, result


def build_read_request(nodes: list[str], sequence: int, request_id: int) -> bytes:
    nodes_encoded = struct.pack("<i", len(nodes))
    for node in nodes:
        nodes_encoded += (
            encode_node_id(node)
            + struct.pack("<I", 13)
            + _string(None)
            + struct.pack("<H", 0)
            + _string(None)
        )
    body = (
        encode_node_id(_TYPE_READ_REQUEST)
        + _request_header(request_id, 10000)
        + struct.pack("<d", 0.0)
        + struct.pack("<I", 2)
        + nodes_encoded
    )
    return body


def build_write_request(values: dict[str, Any], sequence: int, request_id: int) -> bytes:
    encoded = struct.pack("<i", len(values))
    for node, value in values.items():
        encoded += (
            encode_node_id(node)
            + struct.pack("<I", 13)
            + _string(None)
            + b"\x01"  # DataValue encoding mask: value
            + _encode_variant(value)
        )
    return (
        encode_node_id(_TYPE_WRITE_REQUEST)
        + _request_header(request_id, 10000)
        + encoded
    )


def build_message(channel_id: int, token_id: int, sequence: int, request_id: int, body: bytes) -> bytes:
    payload = struct.pack("<I", token_id) + struct.pack("<II", sequence, request_id) + body
    return b"MSG" + b"F" + struct.pack("<II", 12 + len(payload), channel_id) + payload


def _encode_variant(value: Any) -> bytes:
    if isinstance(value, bool):
        return struct.pack("<BB", 1, 1 if value else 0)
    if isinstance(value, int):
        return struct.pack("<Bi", 6, int(value))
    if isinstance(value, float):
        return struct.pack("<Bd", 11, value)
    if isinstance(value, (bytes, bytearray)):
        return struct.pack("<B", 15) + _bytestring(bytes(value))
    return struct.pack("<B", 12) + _string(str(value))


def _decode_variant(reader: _Reader) -> Any:
    encoding = reader.u8()
    array = bool(encoding & 0x80)
    builtin = encoding & 0x3F
    if array:
        length = reader.i32()
        return [_decode_variant_value(reader, builtin) for _ in range(max(0, length))]
    return _decode_variant_value(reader, builtin)


def _decode_variant_value(reader: _Reader, builtin: int) -> Any:
    if builtin == 1:
        return bool(reader.u8())
    if builtin == 2:
        return reader.i8()
    if builtin == 3:
        return reader.u8()
    if builtin == 4:
        return reader.i16()
    if builtin == 5:
        return reader.u16()
    if builtin == 6:
        return reader.i32()
    if builtin == 7:
        return reader.u32()
    if builtin == 8:
        return reader.i64()
    if builtin == 9:
        return reader.u64()
    if builtin == 10:
        return reader.f32()
    if builtin == 11:
        return reader.f64()
    if builtin in (12, 16):
        return reader.string()
    if builtin == 13:
        return _from_ticks(reader.i64())
    if builtin == 14:
        return str(uuid.UUID(bytes_le=reader.take(16)))
    if builtin == 15:
        value = reader.bytestring()
        return base64.b64encode(value).decode("ascii") if value is not None else None
    if builtin in (17, 18):
        return reader.node_id()
    if builtin == 19:
        return reader.u32()
    if builtin == 20:
        namespace = reader.u16()
        return _node_id_text(namespace, "s", reader.string())
    if builtin == 21:
        mask = reader.u8()
        locale = reader.string() if mask & 0x01 else None
        text = reader.string() if mask & 0x02 else None
        return text if text is not None else locale
    if builtin == 22:
        reader.extension_object()
        return None
    if builtin == 24:
        return _decode_variant(reader)
    raise AppError(
        ErrorCode.GW_DECODE_FAILED,
        "OPC UA 变体类型暂不支持",
        details={"builtinType": _BUILTIN_NAMES.get(builtin, builtin)},
    )


def _decode_data_value(reader: _Reader) -> dict[str, Any]:
    mask = reader.u8()
    result: dict[str, Any] = {}
    if mask & 0x01:
        result["value"] = _decode_variant(reader)
    if mask & 0x02:
        result["statusCode"] = reader.u32()
    if mask & 0x04:
        result["sourceTimestamp"] = _from_ticks(reader.i64())
    if mask & 0x08:
        result["serverTimestamp"] = _from_ticks(reader.i64())
    if mask & 0x10:
        result["sourcePicoseconds"] = reader.u16()
    if mask & 0x20:
        result["serverPicoseconds"] = reader.u16()
    return result


def _split_message(data: bytes) -> tuple[str, bytes]:
    if len(data) < 12:
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 消息头不完整")
    message_type = data[:3].decode("ascii", errors="replace")
    size = struct.unpack("<I", data[4:8])[0]
    if size > len(data):
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 消息长度与声明不一致")
    return message_type, data[12:]


def parse_read_response(data: bytes) -> list[dict[str, Any]]:
    message_type, body = _split_message(data)
    if message_type not in ("MSG", "OPN"):
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 消息类型非法", details={"type": message_type})
    reader = _Reader(body)
    reader.u32()  # tokenId
    reader.u32()
    reader.u32()
    node_type = reader.node_id()
    if node_type == _TYPE_SERVICE_FAULT:
        _read_response_header(reader)
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 读取返回 ServiceFault")
    if node_type != _TYPE_READ_RESPONSE:
        raise AppError(
            ErrorCode.GW_DECODE_FAILED,
            "OPC UA 响应类型非 ReadResponse",
            details={"typeId": node_type},
        )
    _read_response_header(reader)
    count = reader.i32()
    return [_decode_data_value(reader) for _ in range(max(0, count))]


def parse_write_response(data: bytes) -> list[int]:
    message_type, body = _split_message(data)
    if message_type != "MSG":
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 写响应消息类型非法")
    reader = _Reader(body)
    reader.u32()
    reader.u32()
    reader.u32()
    node_type = reader.node_id()
    if node_type == _TYPE_SERVICE_FAULT:
        _read_response_header(reader)
        raise AppError(ErrorCode.GW_DECODE_FAILED, "OPC UA 写入返回 ServiceFault")
    _read_response_header(reader)
    count = reader.i32()
    return [reader.u32() for _ in range(max(0, count))]


class OpcUaGateway(ProtocolGateway):
    protocol = Protocol.OPC_UA

    def __init__(self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None) -> None:
        super().__init__(config, mapper, on_uplink, logger)
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._poll_task: asyncio.Task[Any] | None = None
        self._channel_id = 0
        self._token_id = 0
        self._sequence = 0
        self._request_id = 0
        self._device_key = str(config.get("deviceKey") or config.get("device_key") or config.name)
        self._endpoint_url = str(
            config.get("endpointUrl")
            or config.get("endpoint_url")
            or f"opc.tcp://{config.host}:{config.port or 4840}"
        )

    # ------------------------------------------------------------- lifecycle
    async def _start(self) -> None:
        await self._connect()
        self._poll_task = asyncio.create_task(self._poll_loop(), name=f"opcua-{self.config.gateway_id}")

    async def _stop(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._poll_task = None
        await self._close()

    async def _connect(self) -> None:
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.config.host, self.config.port or 4840),
                timeout=self.config.timeout_s,
            )
            self._writer.write(build_hello(self._endpoint_url))
            await self._writer.drain()
            ack = await self._read_message()
            parse_ack(ack)
            self._writer.write(build_open_secure_channel())
            await self._writer.drain()
            opened = await self._read_message()
            result = parse_open_secure_channel(opened)
            self._channel_id = int(result["channelId"])
            self._token_id = int(result["tokenId"])
        except AppError:
            raise
        except (OSError, asyncio.TimeoutError, asyncio.IncompleteReadError) as exc:
            raise AppError(
                ErrorCode.GW_CONNECTION_FAILED,
                "OPC UA 端点连接失败",
                details={"endpoint": self._endpoint_url, "reason": str(exc)},
            ) from exc

    async def _close(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass
        self._reader = None
        self._writer = None

    async def _read_message(self) -> bytes:
        if self._reader is None:
            raise AppError(ErrorCode.GW_NOT_RUNNING, "OPC UA 连接未建立")
        header = await asyncio.wait_for(self._reader.readexactly(8), timeout=self.config.timeout_s)
        size = struct.unpack("<I", header[4:8])[0]
        body = await asyncio.wait_for(
            self._reader.readexactly(max(0, size - 8)), timeout=self.config.timeout_s
        )
        return header + body

    async def _request(self, body_builder: Any) -> bytes:
        if self._writer is None:
            raise AppError(ErrorCode.GW_NOT_RUNNING, "OPC UA 连接未建立")
        self._sequence = (self._sequence + 1) & 0xFFFFFFFF
        self._request_id = (self._request_id + 1) & 0xFFFFFFFF
        body = body_builder(self._sequence, self._request_id)
        self._writer.write(
            build_message(self._channel_id, self._token_id, self._sequence, self._request_id, body)
        )
        await self._writer.drain()
        return await self._read_message()

    async def _poll_loop(self) -> None:
        while True:
            try:
                if self._writer is None:
                    await self._connect()
                    self._state = ConnectionState.CONNECTED
                points = self.mapper.points
                if points:
                    nodes = [point.source for point in points]
                    response = await self._request(
                        lambda sequence, request_id: build_read_request(nodes, sequence, request_id)
                    )
                    values = parse_read_response(response)
                    payload = {
                        node: item.get("value")
                        for node, item in zip(nodes, values)
                        if "value" in item
                    }
                    if payload:
                        await self._emit(
                            UplinkMessage(
                                payload={"nodes": payload},
                                device_key=self._device_key,
                                event_type="telemetry",
                                event_key="opcua.telemetry",
                                raw_code="OPC_UA",
                            )
                        )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 下周期重连
                self._last_error = str(exc)
                self._stats["errors"] += 1
                self._logger.warning("OPC UA 轮询异常 gateway=%s: %s", self.config.gateway_id, exc)
                await self._close()
            await asyncio.sleep(self.config.poll_interval_s)

    # --------------------------------------------------------------- codec
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        if isinstance(frame, dict) and "encoding" not in frame:
            payload = frame.get("nodes") if isinstance(frame.get("nodes"), dict) else frame.get("payload")
            if not isinstance(payload, dict):
                payload = frame
            return UplinkMessage(
                payload={"nodes": payload},
                device_key=frame.get("deviceKey") or self._device_key,
                event_type=str(frame.get("eventType") or "telemetry"),
                event_key=str(frame.get("eventKey") or "opcua.telemetry"),
                raw_code="OPC_UA",
            )
        if isinstance(frame, dict) and frame.get("encoding") == "base64":
            data = base64.b64decode(frame.get("data", ""))
            nodes = list(frame.get("nodes") or [])
            values = parse_read_response(data)
            payload = {
                node: item.get("value")
                for node, item in zip(nodes, values)
                if "value" in item
            }
            return UplinkMessage(
                payload={"nodes": payload},
                device_key=frame.get("deviceKey") or self._device_key,
                event_type="telemetry",
                event_key="opcua.telemetry",
                raw_code="OPC_UA",
            )
        raise AppError(
            ErrorCode.GW_DECODE_FAILED,
            "OPC UA 上行帧需为 nodes 对象或带 nodes 的 base64 ReadResponse",
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        params = dict(command.params or {})
        nodes = params.get("nodes") if isinstance(params.get("nodes"), dict) else None
        if nodes is None:
            node = params.get("node") or params.get("nodeId")
            if not node:
                raise AppError(ErrorCode.GW_ENCODE_FAILED, "OPC UA 下行缺少 node/nodeId")
            nodes = {str(node): params.get("value")}
        body = build_write_request(nodes, 0, 0)
        return {
            "nodes": nodes,
            "frame": bytes_to_frame(
                build_message(self._channel_id, self._token_id, 0, 0, body)
            ),
        }

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        sent = False
        if self._writer is not None and self._state == ConnectionState.CONNECTED:
            nodes = encoded["nodes"]
            response = await self._request(
                lambda sequence, request_id: build_write_request(nodes, sequence, request_id)
            )
            statuses = parse_write_response(response)
            sent = all(status == 0 for status in statuses)
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": sent}
