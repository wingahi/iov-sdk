"""结构化 JSON 日志：必含 tenantId/deviceId/driverId/traceId/errorCode/耗时/结果。"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel import actor_ctx, request_id_ctx, tenant_id_ctx, trace_id_ctx


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "ts": datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "requestId": request_id_ctx.get(),
            "traceId": trace_id_ctx.get(),
            "tenantId": tenant_id_ctx.get(),
            "actor": actor_ctx.get(),
        }
        for key in ("device_id", "driver_id", "error_code", "duration_ms", "result"):
            value = getattr(record, key, None)
            if value is not None:
                payload[_camel(key)] = value
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, ensure_ascii=False, default=str)


def _camel(value: str) -> str:
    head, *rest = value.split("_")
    return head + "".join(part.capitalize() for part in rest)


def configure_logging(level: str = "INFO") -> None:
    handler = logging.StreamHandler()
    handler.setFormatter(JsonFormatter())
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level.upper())
