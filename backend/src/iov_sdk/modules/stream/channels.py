"""北向实时通道事件总线（WebSocket / SSE / gRPC 共用）。

normalizer 写入标准事件后把 envelope 投递到本总线；每个在线连接持有独立
有界队列与令牌桶。队列满表示慢消费者：丢弃并标记 overflow，由通道循环
发送 ``SCALE_BACKPRESSURE`` 后断开，避免拖垮进程。订阅过滤复用
``EventService`` 的 filter 语义（deviceIds/siteIds/deviceTypes/eventTypes/levels）。

事件载荷与 Webhook/MQTT 一致：``{"subscriptionId": "...", "event": {...}}``，
其中 ``event`` 字段为 snake_case 标准 envelope。
"""

from __future__ import annotations

import asyncio
import json
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any, Mapping
from uuid import UUID

from pydantic import ValidationError

from iov_sdk.contracts.governance import SubscriptionFilter
from iov_sdk.infra.repo import DeviceRegistryRepository
from iov_sdk.kernel import uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.stream.event_service import (
    filter_matches,
    jsonable,
    needs_device_scope,
)
from iov_sdk.settings import Settings

_FILTER_FIELDS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("deviceTypes", ("deviceTypes", "device_types", "deviceType")),
    ("siteIds", ("siteIds", "site_ids", "siteId")),
    ("deviceIds", ("deviceIds", "device_ids", "deviceId")),
    ("eventTypes", ("eventTypes", "event_types", "eventType")),
    ("levels", ("levels", "level")),
)


def _query_values(query: Mapping[str, Any], names: tuple[str, ...]) -> list[str]:
    values: list[str] = []
    for name in names:
        getter = getattr(query, "getlist", None)
        raw = getter(name) if callable(getter) else None
        if raw is None:
            value = query.get(name)
            raw = [value] if value is not None else []
        for item in raw:
            if item is None:
                continue
            values.extend(part.strip() for part in str(item).split(",") if part.strip())
    return values


def filter_from_query(query: Mapping[str, Any]) -> dict[str, Any]:
    """把 SSE/WS 的 query 参数解析为与 REST ``filter`` 相同的结构。"""
    raw_filter = query.get("filter")
    if raw_filter:
        try:
            data = json.loads(str(raw_filter))
        except json.JSONDecodeError as exc:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "filter 必须是合法 JSON") from exc
        if not isinstance(data, dict):
            raise AppError(ErrorCode.INVALID_ARGUMENT, "filter 必须是 JSON 对象")
        return validate_filter(data)

    data: dict[str, Any] = {}
    for target, names in _FILTER_FIELDS:
        values = _query_values(query, names)
        if values:
            data[target] = values
    return validate_filter(data)


def validate_filter(data: Mapping[str, Any] | None) -> dict[str, Any]:
    try:
        parsed = SubscriptionFilter.model_validate(dict(data or {}))
    except ValidationError as exc:
        raise AppError(
            ErrorCode.INVALID_ARGUMENT,
            "过滤条件校验失败",
            details={"errors": exc.errors(include_url=False, include_context=False)},
        ) from exc
    return parsed.model_dump(by_alias=True, mode="json")


@dataclass(eq=False)
class ChannelSubscriber:
    subscription_id: UUID
    tenant_id: UUID
    filter: dict[str, Any]
    queue: asyncio.Queue[dict[str, Any]]
    max_events_per_s: int
    dropped: int = 0
    overflow: bool = False
    _tokens: float = 0.0
    _last_refill: float = field(default_factory=time.monotonic)

    def __post_init__(self) -> None:
        # 初始令牌桶装满，避免连接建立后的第一条事件被限流丢弃。
        self._tokens = float(self.max_events_per_s)

    def offer(self, payload: dict[str, Any]) -> None:
        """非阻塞投递；限流或队列满时丢弃并计数，由通道循环决定断开。"""
        now = time.monotonic()
        if self.max_events_per_s > 0:
            elapsed = max(0.0, now - self._last_refill)
            self._tokens = min(
                float(self.max_events_per_s),
                self._tokens + elapsed * self.max_events_per_s,
            )
            self._last_refill = now
            if self._tokens < 1:
                self.dropped += 1
                return
            self._tokens -= 1
        try:
            self.queue.put_nowait(payload)
        except asyncio.QueueFull:
            self.dropped += 1
            self.overflow = True


class NorthboundChannelHub:
    """进程内实时事件总线；连接与订阅由各通道入口管理。"""

    def __init__(self, settings: Settings, registry: DeviceRegistryRepository) -> None:
        self._settings = settings
        self._registry = registry
        self._subscribers: set[ChannelSubscriber] = set()
        self._tenant_counts: dict[str, int] = {}
        self._recent: deque[tuple[str, str, dict[str, Any]]] = deque(
            maxlen=max(0, int(settings.northbound_stream_replay_buffer))
        )

    async def open_subscription(
        self, tenant_id: UUID, filter_: dict[str, Any]
    ) -> ChannelSubscriber:
        if len(self._subscribers) >= self._settings.northbound_stream_max_connections:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "实时通道连接数已达上限",
                details={"limit": self._settings.northbound_stream_max_connections},
            )
        tenant_key = str(tenant_id)
        current = self._tenant_counts.get(tenant_key, 0)
        if current >= self._settings.northbound_stream_max_connections_per_tenant:
            raise AppError(
                ErrorCode.TENANT_QUOTA_EXCEEDED,
                "租户实时通道连接数已达上限",
                details={
                    "tenantId": tenant_key,
                    "limit": self._settings.northbound_stream_max_connections_per_tenant,
                },
            )
        subscriber = ChannelSubscriber(
            subscription_id=uuid7(),
            tenant_id=tenant_id,
            filter=filter_,
            queue=asyncio.Queue(maxsize=max(1, self._settings.northbound_stream_queue_size)),
            max_events_per_s=max(0, self._settings.northbound_stream_max_events_per_s),
        )
        self._subscribers.add(subscriber)
        self._tenant_counts[tenant_key] = current + 1
        return subscriber

    def close_subscription(self, subscriber: ChannelSubscriber) -> None:
        self._subscribers.discard(subscriber)
        tenant_key = str(subscriber.tenant_id)
        remaining = self._tenant_counts.get(tenant_key, 1) - 1
        if remaining > 0:
            self._tenant_counts[tenant_key] = remaining
        else:
            self._tenant_counts.pop(tenant_key, None)

    async def publish(self, envelope: dict[str, Any]) -> int:
        """向所有匹配订阅投递；返回实际入队连接数。"""
        try:
            tenant_id = UUID(str(envelope.get("tenant_id")))
        except (TypeError, ValueError):
            return 0
        event_id = str(envelope.get("event_id") or "")
        if event_id and self._recent.maxlen:
            self._recent.append((str(tenant_id), event_id, envelope))

        subscribers = [
            item for item in self._subscribers if str(item.tenant_id) == str(tenant_id)
        ]
        if not subscribers:
            return 0
        scope: dict[str, Any] | None = None
        if any(needs_device_scope(item.filter) for item in subscribers):
            scope = await self._device_scope(tenant_id, envelope.get("device_id"))
        event = jsonable(envelope)
        delivered = 0
        for subscriber in subscribers:
            if not filter_matches(subscriber.filter, envelope, scope):
                continue
            subscriber.offer(
                {"subscriptionId": str(subscriber.subscription_id), "event": event}
            )
            delivered += 1
        return delivered

    async def replay_after(
        self, subscriber: ChannelSubscriber, last_event_id: str
    ) -> list[dict[str, Any]]:
        """SSE Last-Event-ID 续传：仅回放仍在环形缓冲内且匹配过滤的事件。"""
        if not last_event_id or not self._recent.maxlen:
            return []
        entries = list(self._recent)
        index = next(
            (
                position
                for position, (_, event_id, _) in enumerate(entries)
                if event_id == last_event_id
            ),
            None,
        )
        if index is None:
            return []
        replayed: list[dict[str, Any]] = []
        for tenant_key, _, envelope in entries[index + 1 :]:
            if tenant_key != str(subscriber.tenant_id):
                continue
            scope = (
                await self._device_scope(subscriber.tenant_id, envelope.get("device_id"))
                if needs_device_scope(subscriber.filter)
                else None
            )
            if not filter_matches(subscriber.filter, envelope, scope):
                continue
            replayed.append(
                {
                    "subscriptionId": str(subscriber.subscription_id),
                    "event": jsonable(envelope),
                }
            )
        return replayed

    def stats(self) -> dict[str, Any]:
        return {
            "activeConnections": len(self._subscribers),
            "activeTenants": len(self._tenant_counts),
            "replayBufferSize": len(self._recent),
        }

    async def _device_scope(
        self, tenant_id: UUID, device_id: Any
    ) -> dict[str, Any] | None:
        try:
            device_uuid = UUID(str(device_id))
        except (TypeError, ValueError):
            return None
        device = await self._registry.get_device(tenant_id, device_uuid)
        if device is None:
            return None
        model = await self._registry.get_device_model(tenant_id, device["model_id"])
        return {
            "device_id": str(device["device_id"]),
            "site_id": str(device["site_id"]) if device.get("site_id") else None,
            "device_type": (model or {}).get("device_type"),
        }
