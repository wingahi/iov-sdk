"""SIP / GB28181 信令网关。

按《04》§3.6 仅处理 SIP 信令面（注册、心跳、MESSAGE/XML 目录与点播信令），
媒体面为独立专项；网关将信令解析为生命周期/事件上行，并编码下行 MESSAGE。
"""

from __future__ import annotations

import asyncio
import logging
import re
import uuid
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    frame_to_bytes,
)

_SIP_USER_RE = re.compile(r"sip:([^@;>\s]+)(?:@[^;>\s]*)?", re.IGNORECASE)
_XML_TAG_RE = re.compile(r"<(?P<tag>[A-Za-z_][\w.-]*)>(?P<value>[^<]*)</(?P=tag)>")


def parse_sip_message(text: str) -> dict[str, Any]:
    normalized = text.replace("\r\n", "\n").strip("\n")
    lines = normalized.split("\n")
    if not lines or not lines[0].strip():
        raise AppError(ErrorCode.GW_DECODE_FAILED, "SIP 消息为空")
    start_line = lines[0].strip()
    headers: dict[str, str] = {}
    index = 1
    while index < len(lines) and lines[index].strip():
        line = lines[index]
        if ":" not in line:
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "SIP 头格式非法",
                details={"line": line[:120]},
            )
        name, value = line.split(":", 1)
        headers[name.strip().lower()] = value.strip()
        index += 1
    body = "\n".join(lines[index + 1 :]) if index < len(lines) else ""
    return {"startLine": start_line, "headers": headers, "body": body}


def sip_method(parsed: dict[str, Any]) -> str:
    return str(parsed.get("startLine", "")).split(" ", 1)[0].upper()


def sip_device_key(headers: dict[str, str]) -> str | None:
    for name in ("x-device-id", "from", "to", "contact"):
        value = headers.get(name)
        if not value:
            continue
        match = _SIP_USER_RE.search(value)
        if match:
            return match.group(1)
    return None


def build_sip_message(
    method: str,
    uri: str,
    headers: dict[str, str],
    body: str = "",
) -> str:
    default_headers = {
        "Via": "SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK" + uuid.uuid4().hex[:12],
        "Max-Forwards": "70",
        "From": f"<sip:platform@{uri.split('@')[-1]}>;tag={uuid.uuid4().hex[:8]}",
        "To": f"<{uri}>",
        "Call-ID": uuid.uuid4().hex,
        "CSeq": f"1 {method}",
        "Content-Type": "application/MANSCDP+xml",
    }
    default_headers.update(headers)
    if body:
        default_headers["Content-Length"] = str(len(body.encode("utf-8")))
    else:
        default_headers.setdefault("Content-Length", "0")
    lines = [f"{method} {uri} SIP/2.0"]
    lines.extend(f"{name}: {value}" for name, value in default_headers.items())
    lines.append("")
    lines.append(body)
    return "\r\n".join(lines)


def build_sip_response(request: dict[str, Any], status_code: int = 200, reason: str = "OK") -> str:
    headers = request.get("headers", {})
    response_headers: dict[str, str] = {}
    for name in ("via", "from", "to", "call-id", "cseq"):
        if name in headers:
            response_headers[name] = headers[name]
    to_value = response_headers.get("to", "")
    if to_value and "tag=" not in to_value.lower():
        response_headers["to"] = f"{to_value};tag={uuid.uuid4().hex[:8]}"
    response_headers["Content-Length"] = "0"
    lines = [f"SIP/2.0 {status_code} {reason}"]
    lines.extend(f"{name}: {value}" for name, value in response_headers.items())
    lines.append("")
    lines.append("")
    return "\r\n".join(lines)


def parse_xml_fields(xml: str) -> dict[str, str]:
    return {match.group("tag"): match.group("value").strip() for match in _XML_TAG_RE.finditer(xml)}


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


class _SipProtocol(asyncio.DatagramProtocol):
    def __init__(self, gateway: "SipGateway") -> None:
        self._gateway = gateway

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        asyncio.ensure_future(self._gateway.handle_datagram(data, addr))

    def error_received(self, exc: Exception) -> None:
        self._gateway._last_error = str(exc)


class SipGateway(ProtocolGateway):
    protocol = Protocol.SIP

    def __init__(self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None) -> None:
        super().__init__(config, mapper, on_uplink, logger)
        self._transport: asyncio.DatagramTransport | None = None
        self._addrs: dict[str, tuple[str, int]] = {}
        self._domain = str(config.get("domain") or config.get("sipDomain") or "127.0.0.1")
        self._server_id = str(config.get("serverId") or "34020000002000000001")

    # ------------------------------------------------------------- lifecycle
    async def _start(self) -> None:
        loop = asyncio.get_running_loop()
        transport, _ = await loop.create_datagram_endpoint(
            lambda: _SipProtocol(self),
            local_addr=(self.config.host, self.config.port or 5060),
        )
        self._transport = transport  # type: ignore[assignment]

    async def _stop(self) -> None:
        if self._transport is not None:
            self._transport.close()
            self._transport = None
        self._addrs.clear()

    async def handle_datagram(self, data: bytes, addr: tuple[str, int]) -> None:
        try:
            text = data.decode("utf-8", errors="replace")
            parsed = parse_sip_message(text)
            method = sip_method(parsed)
            device_key = sip_device_key(parsed.get("headers", {}))
            if device_key:
                self._addrs[device_key] = addr
                self._record_connection(device_key, remote_addr=f"{addr[0]}:{addr[1]}")
            # 只对 SIP 请求回 200；对响应/重传响应不再回包，避免信令环。
            if self._transport is not None and not parsed["startLine"].upper().startswith("SIP/2.0"):
                self._transport.sendto(build_sip_response(parsed).encode("utf-8"), addr)
            message = await self.decode_uplink({"message": text})
            if device_key:
                message.device_key = message.device_key or device_key
            await self._emit(message)
        except AppError as exc:
            self._stats["errors"] += 1
            self._logger.warning("SIP 信令解码失败 remote=%s code=%s: %s", addr, exc.code, exc.message)

    # --------------------------------------------------------------- codec
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        if isinstance(frame, dict) and not any(key in frame for key in ("message", "raw", "text")):
            payload = frame.get("payload") if isinstance(frame.get("payload"), dict) else frame
            return UplinkMessage(
                payload=payload,
                device_key=frame.get("deviceKey"),
                event_type=str(frame.get("eventType") or "event"),
                event_key=str(frame.get("eventKey") or "sip.event"),
                raw_code="SIP",
            )
        if isinstance(frame, dict):
            raw = frame.get("message") or frame.get("raw") or frame.get("text") or ""
        else:
            raw = frame_to_bytes(frame).decode("utf-8", errors="replace")
        parsed = parse_sip_message(str(raw))
        method = sip_method(parsed)
        headers = parsed.get("headers", {})
        body = str(parsed.get("body") or "")
        device_key = sip_device_key(headers)
        if method == "REGISTER":
            return UplinkMessage(
                payload={
                    "method": "REGISTER",
                    "deviceKey": device_key,
                    "contact": headers.get("contact"),
                    "expires": headers.get("expires"),
                    "headers": headers,
                },
                device_key=device_key,
                event_type="lifecycle",
                event_key="sip.register",
                raw_code="SIP",
            )
        if method == "MESSAGE":
            if not body.strip():
                return UplinkMessage(
                    payload={"method": "MESSAGE", "keepalive": True},
                    device_key=device_key,
                    event_type="lifecycle",
                    event_key="sip.keepalive",
                    raw_code="SIP",
                )
            fields = parse_xml_fields(body)
            cmd_type = fields.get("CmdType") or "Notify"
            device_key = fields.get("DeviceID") or device_key
            return UplinkMessage(
                payload={
                    "method": "MESSAGE",
                    "cmdType": cmd_type,
                    "deviceId": fields.get("DeviceID"),
                    "fields": fields,
                    "xml": body,
                    "headers": headers,
                },
                device_key=device_key,
                event_type="event",
                event_key=f"gb28181.{cmd_type.lower()}",
                raw_code="SIP",
            )
        return UplinkMessage(
            payload={"method": method, "startLine": parsed.get("startLine"), "headers": headers, "body": body},
            device_key=device_key,
            event_type="event",
            event_key=f"sip.{method.lower()}",
            raw_code="SIP",
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        if not command.device_key:
            raise AppError(ErrorCode.GW_ENCODE_FAILED, "SIP 下行缺少 deviceKey")
        params = dict(command.params or {})
        cmd_type = str(params.get("cmdType") or command.service or "Control")
        device_id = str(params.get("deviceId") or command.device_key)
        sn = str(params.get("sn") or 1)
        if params.get("xml"):
            body = str(params["xml"])
        else:
            extra = "".join(
                f"<{key}>{value}</{key}>"
                for key, value in params.items()
                if key not in ("cmdType", "deviceId", "sn", "xml")
            )
            body = (
                '<?xml version="1.0" encoding="GB2312"?>\n'
                "<Control>\n"
                f"  <CmdType>{cmd_type}</CmdType>\n"
                f"  <SN>{sn}</SN>\n"
                f"  <DeviceID>{device_id}</DeviceID>\n"
                f"  {extra}\n"
                "</Control>"
            )
        target = f"sip:{device_id}@{self._domain}"
        message = build_sip_message(
            "MESSAGE",
            target,
            {
                "From": f"<sip:{self._server_id}@{self._domain}>",
                "To": f"<{target}>",
                "Content-Type": "application/MANSCDP+xml",
            },
            body,
        )
        return {
            "method": "MESSAGE",
            "target": target,
            "contentType": "application/MANSCDP+xml",
            "message": message,
        }

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        sent = False
        addr = self._addrs.get(command.device_key or "")
        if addr is not None and self._transport is not None:
            self._transport.sendto(encoded["message"].encode("utf-8"), addr)
            sent = True
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": sent}
