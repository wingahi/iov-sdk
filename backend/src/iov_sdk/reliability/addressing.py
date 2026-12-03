"""连接寻址与重定向（《05》§2.10/§4.4/§5.2）。

HTTP 用 307/308 或 503 + Retry-After + X-Cell-Endpoint；MQTT 5 用 DISCONNECT
``0x9C + Server Reference``；MQTT 3.1.1/私有 TCP 用端点列表 + 关闭重连。
设备优先使用预置/last-known 端点，全局 LB/DNS 只做首次引导与兜底。
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any

from iov_sdk.reliability.routing import RoutingService

MQTT_DISCONNECT_MOVED = 0x9C


@dataclass
class AddressDecision:
    result: str
    endpoint: str | None = None
    endpoint_list: list[str] = field(default_factory=list)
    http_status: int | None = None
    retry_after_s: int | None = None
    headers: dict[str, str] = field(default_factory=dict)
    mqtt_disconnect_code: int | None = None
    jitter_s: float = 0.0
    reason: str | None = None

    def as_dict(self) -> dict[str, Any]:
        return {
            "result": self.result,
            "endpoint": self.endpoint,
            "endpointList": self.endpoint_list,
            "httpStatus": self.http_status,
            "retryAfter": self.retry_after_s,
            "headers": self.headers,
            "mqttDisconnectCode": self.mqtt_disconnect_code,
            "jitterSeconds": round(self.jitter_s, 3),
            "reason": self.reason,
        }


class AdmissionLimiter:
    """Cell 准入限速（默认 ≥1,300 连接/秒）。"""

    def __init__(self, per_second: int = 1300) -> None:
        self._rate = per_second
        self._window_start = time.time()
        self._count = 0

    def allow(self) -> bool:
        now = time.time()
        if now - self._window_start >= 1.0:
            self._window_start = now
            self._count = 0
        if self._count >= self._rate:
            return False
        self._count += 1
        return True


class ConnectionAddressing:
    def __init__(
        self,
        routing: RoutingService,
        *,
        jitter_range: tuple[int, int] = (0, 300),
        admission_per_s: int = 1300,
    ) -> None:
        self._routing = routing
        self._jitter_range = jitter_range
        self._limiter = AdmissionLimiter(admission_per_s)

    def _endpoints(self, cell_id: str) -> list[str]:
        cell = self._routing.table.cells.get(cell_id) or {}
        endpoint = cell.get("endpoint") or {}
        if isinstance(endpoint, dict):
            values = endpoint.get("endpoints")
            if isinstance(values, list):
                return [str(item) for item in values]
            if endpoint.get("url"):
                return [str(endpoint["url"])]
        return []

    def resolve(
        self,
        *,
        protocol: str,
        device_id: str,
        current_cell: str | None,
        last_cell: str | None = None,
        lease_epoch: int | None = None,
    ) -> AddressDecision:
        target = self._routing.resolve(device_id, last_cell=last_cell, lease_epoch=lease_epoch)
        endpoints = self._endpoints(target)
        endpoint = endpoints[0] if endpoints else None
        jitter = random.uniform(*self._jitter_range)
        stale = self._routing.degraded
        if current_cell == target:
            if not self._limiter.allow():
                return AddressDecision(
                    result="retry",
                    endpoint=endpoint,
                    endpoint_list=endpoints,
                    retry_after_s=1,
                    jitter_s=jitter,
                    reason="admission_limited",
                )
            return AddressDecision(
                result="connect",
                endpoint=endpoint,
                endpoint_list=endpoints,
                jitter_s=jitter,
                reason="route_cache_stale" if stale else None,
            )
        if protocol in ("http", "https"):
            headers = {"X-Cell-Endpoint": endpoint or ""}
            return AddressDecision(
                result="redirect",
                endpoint=endpoint,
                endpoint_list=endpoints,
                http_status=307 if endpoint else 503,
                retry_after_s=1 if not endpoint else None,
                headers=headers,
                jitter_s=jitter,
                reason="cell_migrated",
            )
        if protocol.startswith("mqtt5"):
            return AddressDecision(
                result="redirect",
                endpoint=endpoint,
                endpoint_list=endpoints,
                mqtt_disconnect_code=MQTT_DISCONNECT_MOVED,
                jitter_s=jitter,
                reason="cell_migrated",
            )
        return AddressDecision(
            result="redirect",
            endpoint=endpoint,
            endpoint_list=endpoints,
            retry_after_s=1,
            jitter_s=jitter,
            reason="endpoint_switch",
        )
