"""HTTP 协议网关：设备/第三方平台以 HTTP 回调方式上报与接收指令。"""

from __future__ import annotations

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


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


class HttpGateway(ProtocolGateway):
    """HTTP 网关无监听 socket；入口由 ``/v1/gateways/{id}/ingest`` 路由提供。"""

    protocol = Protocol.HTTP

    def __init__(self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None) -> None:
        super().__init__(config, mapper, on_uplink, logger)

    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        data = parse_json_frame(frame)
        if not isinstance(data, dict):
            data = {"value": data}
        payload = data.get("payload") if isinstance(data.get("payload"), dict) else data.get("data")
        if not isinstance(payload, dict):
            payload = data
        device_key = data.get("deviceKey") or data.get("device_key")
        event_type = data.get("eventType") or data.get("event_type") or "telemetry"
        event_key = data.get("eventKey") or data.get("event_key") or "http.report"
        return UplinkMessage(
            payload=payload,
            device_key=device_key,
            event_type=str(event_type),
            event_key=str(event_key),
            level=str(data.get("level") or "info"),
            device_ts=_parse_dt(data.get("deviceTs") or data.get("device_ts")),
            raw_code=str(data.get("rawCode") or "HTTP"),
            metadata={"path": self.config.get("path", "/ingest")},
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        path = str(command.params.get("path") or self.config.get("downlinkPath") or "/down")
        payload = {
            "commandId": command.command_id,
            "deviceKey": command.device_key,
            "service": command.service,
            "params": command.params,
            "timeoutMs": command.timeout_ms,
        }
        return {
            "method": str(self.config.get("downlinkMethod") or "POST"),
            "path": path,
            "body": payload,
            "headers": {"Content-Type": "application/json"},
        }

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": False, "reason": "HTTP 网关由设备侧回调端点接收"}
