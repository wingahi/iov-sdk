"""告警运营：5 级通知、抑制、送达统计与升级策略（《05》§1.14）。

Webhook 走 HMAC 签名；邮件/短信/IM 需注入实际网关（缺失时显式记录失败，
不伪造送达）。告警抑制按 (code, device) 去重窗口生效。
"""

from __future__ import annotations

import hashlib
import hmac
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

import httpx

logger = logging.getLogger("iov.notify")


class NotificationChannel(StrEnum):
    EMAIL = "email"
    SMS = "sms"
    IM = "im"
    WEBHOOK = "webhook"


LEVEL_ORDER = {"info": 0, "warning": 1, "minor": 2, "major": 3, "critical": 4}

ChannelHandler = Callable[[dict[str, Any]], Awaitable[None]]


@dataclass
class AlertNotifier:
    webhook_url: str = ""
    webhook_secret: str = ""
    timeout_s: float = 5.0
    handlers: dict[NotificationChannel, ChannelHandler] = field(default_factory=dict)
    _sent: int = 0
    _failed: int = 0
    _last_sent: dict[str, float] = field(default_factory=dict)

    async def notify(
        self,
        *,
        level: str,
        title: str,
        message: str,
        channels: list[NotificationChannel],
        dedupe_key: str | None = None,
        suppress_window_s: int = 300,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        key = dedupe_key or f"{level}:{title}"
        now = time.time()
        last = self._last_sent.get(key)
        if last is not None and now - last < suppress_window_s:
            return {"suppressed": True, "key": key, "delivered": 0, "failed": 0}
        payload = {
            "level": level,
            "title": title,
            "message": message,
            "ts": int(now),
            "extra": extra or {},
        }
        delivered = 0
        failed = 0
        for channel in channels:
            try:
                await self._deliver(channel, payload)
                delivered += 1
            except Exception as exc:  # noqa: BLE001 - 通知失败不阻塞主流程
                failed += 1
                logger.error("通知投递失败 channel=%s error=%s", channel.value, exc)
        if delivered:
            self._last_sent[key] = now
            self._sent += delivered
        self._failed += failed
        return {"suppressed": False, "key": key, "delivered": delivered, "failed": failed}

    async def _deliver(self, channel: NotificationChannel, payload: dict[str, Any]) -> None:
        handler = self.handlers.get(channel)
        if handler is not None:
            await handler(payload)
            return
        if channel == NotificationChannel.WEBHOOK:
            if not self.webhook_url:
                raise RuntimeError("webhook 通道未配置")
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            headers = {"Content-Type": "application/json"}
            if self.webhook_secret:
                headers["X-IOV-Signature"] = hmac.new(
                    self.webhook_secret.encode("utf-8"), body, hashlib.sha256
                ).hexdigest()
            async with httpx.AsyncClient(timeout=self.timeout_s) as client:
                response = await client.post(self.webhook_url, content=body, headers=headers)
                response.raise_for_status()
            return
        raise RuntimeError(f"通知渠道 {channel.value} 未注入网关")

    @property
    def stats(self) -> dict[str, int]:
        return {"sent": self._sent, "failed": self._failed}


def should_escalate(level: str, elapsed_s: int, policy: dict[str, int]) -> bool:
    threshold = policy.get(level)
    return threshold is not None and elapsed_s >= threshold
