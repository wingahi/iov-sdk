"""私有 TCP 协议网关：长度前缀/换行分隔帧，适配厂商私有 JSON 协议。"""

from __future__ import annotations

import asyncio
import base64
import json
import logging
import struct
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    bytes_to_frame,
    frame_to_bytes,
    parse_json_frame,
)

_MAX_FRAME_BYTES = 1_048_576


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


def encode_frame(payload: dict[str, Any], framing: str = "length-prefixed") -> bytes:
    body = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    if framing == "newline":
        return body + b"\n"
    return struct.pack(">I", len(body)) + body


def decode_frame(data: bytes, framing: str = "length-prefixed") -> dict[str, Any]:
    if framing == "newline":
        body = data.rstrip(b"\r\n")
    else:
        if len(data) < 4:
            raise AppError(ErrorCode.GW_DECODE_FAILED, "TCP 帧长度不足")
        size = struct.unpack(">I", data[:4])[0]
        body = data[4 : 4 + size]
        if len(body) != size:
            raise AppError(ErrorCode.GW_DECODE_FAILED, "TCP 帧长度与声明不一致")
    try:
        parsed = json.loads(body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(
            ErrorCode.GW_DECODE_FAILED,
            "TCP JSON 帧解析失败",
            details={"reason": str(exc)},
        ) from exc
    if not isinstance(parsed, dict):
        return {"value": parsed}
    return parsed


class TcpGateway(ProtocolGateway):
    protocol = Protocol.TCP

    def __init__(
        self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None
    ) -> None:
        super().__init__(config, mapper, on_uplink, logger)
        self._server: asyncio.AbstractServer | None = None
        self._writers: dict[str, asyncio.StreamWriter] = {}
        self._framing = str(config.get("framing") or "length-prefixed")
        self._max_frame = int(config.get("maxFrameBytes") or _MAX_FRAME_BYTES)

    # ------------------------------------------------------------- lifecycle
    async def _start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_connection, self.config.host, self.config.port, limit=self._max_frame
        )

    async def _stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        for writer in list(self._writers.values()):
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:  # noqa: BLE001 - 关闭失败不影响收敛
                pass
        self._writers.clear()

    async def _handle_connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        remote_addr = f"{peer[0]}:{peer[1]}" if peer else ""
        device_key = ""
        try:
            while True:
                data = await self._read_frame(reader)
                if data is None:
                    break
                frame = decode_frame(data, self._framing)
                if not device_key:
                    candidate = frame.get("deviceKey") or frame.get("device_key")
                    if candidate:
                        device_key = str(candidate)
                        self._writers[device_key] = writer
                        self._record_connection(device_key, remote_addr=remote_addr)
                message = await self.decode_uplink(frame)
                message.device_key = message.device_key or device_key or None
                if message.device_key:
                    self._record_connection(message.device_key, remote_addr=remote_addr)
                await self._emit(message)
        except asyncio.IncompleteReadError:
            pass
        except Exception as exc:  # noqa: BLE001 - 单连接异常隔离
            self._last_error = str(exc)
            self._stats["errors"] += 1
            self._logger.warning("TCP 连接处理异常 remote=%s: %s", remote_addr, exc)
        finally:
            if device_key:
                self._writers.pop(device_key, None)
                self._drop_connection(device_key)
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass

    async def _read_frame(self, reader: asyncio.StreamReader) -> bytes | None:
        if self._framing == "newline":
            line = await reader.readline()
            return line or None
        header = await reader.readexactly(4)
        if not header:
            return None
        size = struct.unpack(">I", header)[0]
        if size == 0 or size > self._max_frame:
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "TCP 帧长度非法",
                details={"size": size, "max": self._max_frame},
            )
        body = await reader.readexactly(size)
        return header + body

    # --------------------------------------------------------------- codec
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        if isinstance(frame, dict) and frame.get("encoding") == "base64":
            raw = base64.b64decode(frame.get("data", ""))
            try:
                data = decode_frame(raw, self._framing)
            except AppError:
                data = parse_json_frame(raw)
        elif isinstance(frame, dict):
            data = frame
        else:
            raw = frame_to_bytes(frame)
            if raw.lstrip().startswith(b"{"):
                data = parse_json_frame(raw)
            else:
                try:
                    data = decode_frame(raw, self._framing)
                except AppError:
                    data = parse_json_frame(raw)
        if not isinstance(data, dict):
            data = {"value": data}
        payload = data.get("payload") if isinstance(data.get("payload"), dict) else data.get("data")
        if not isinstance(payload, dict):
            payload = {
                key: value
                for key, value in data.items()
                if key not in ("deviceKey", "eventType", "eventKey", "deviceTs")
            }
        return UplinkMessage(
            payload=payload,
            device_key=data.get("deviceKey") or data.get("device_key"),
            event_type=str(data.get("eventType") or "telemetry"),
            event_key=str(data.get("eventKey") or "tcp.report"),
            level=str(data.get("level") or "info"),
            device_ts=_parse_dt(data.get("deviceTs")),
            raw_code=str(data.get("rawCode") or "TCP"),
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        payload = {
            "commandId": command.command_id,
            "service": command.service,
            "params": command.params,
            "timeoutMs": command.timeout_ms,
        }
        return bytes_to_frame(encode_frame(payload, self._framing))

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        sent = False
        writer = self._writers.get(command.device_key or "")
        if writer is not None and self._state.value == "CONNECTED":
            writer.write(base64.b64decode(encoded["data"]))
            await writer.drain()
            sent = True
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": sent}
