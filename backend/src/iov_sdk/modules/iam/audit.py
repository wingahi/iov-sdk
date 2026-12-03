"""审计分级：安全关键同步/持久队列（RPO 0），运营审计异步（RPO ≤1 min）。

禁止“审计失败一律不阻断”。安全关键审计失败时本实现以异常阻断请求，
并尝试写入 Redis 持久队列作为补偿；运营审计失败不阻断但告警。
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any
from uuid import UUID

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import AuditRepository
from iov_sdk.kernel.errors import AppError

logger = logging.getLogger("iov.audit")

_QUEUE_KEY = "audit:ops:queue"


class AuditService:
    def __init__(self, repo: AuditRepository, redis: RedisStore) -> None:
        self._repo = repo
        self._redis = redis
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=10_000)
        self._worker: asyncio.Task[None] | None = None

    async def start(self) -> None:
        if self._worker is None:
            self._worker = asyncio.create_task(self._drain(), name="audit-operational-worker")

    async def stop(self) -> None:
        if self._worker is not None:
            self._worker.cancel()
            try:
                await self._worker
            except asyncio.CancelledError:
                pass
            self._worker = None

    async def record_critical(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        action: str,
        target: str,
        result: str,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        try:
            return await self._repo.append(
                tenant_id,
                actor=actor,
                action=action,
                target=target,
                result=result,
                security_critical=True,
                before=before,
                after=after,
            )
        except AppError as exc:
            await self._persist_fallback(tenant_id, action, target, before, after, result)
            raise AppError(
                exc.code,
                "安全关键审计写入失败，操作已阻断",
                details={"action": action} if exc.details is None else exc.details,
            ) from exc

    def record_operational(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        action: str,
        target: str,
        result: str,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
    ) -> None:
        entry = {
            "tenant_id": str(tenant_id),
            "actor": actor,
            "action": action,
            "target": target,
            "result": result,
            "before": before,
            "after": after,
        }
        try:
            self._queue.put_nowait(entry)
        except asyncio.QueueFull:
            logger.error("运营审计队列已满，转 Redis 持久队列 action=%s", action)
            asyncio.create_task(self._push_redis(entry))

    async def _drain(self) -> None:
        while True:
            entry = await self._queue.get()
            try:
                await self._repo.append(
                    UUID(entry["tenant_id"]),
                    actor=entry["actor"],
                    action=entry["action"],
                    target=entry["target"],
                    result=entry["result"],
                    security_critical=False,
                    before=entry["before"],
                    after=entry["after"],
                )
            except AppError:
                logger.exception("运营审计写入失败，转 Redis 队列 action=%s", entry["action"])
                await self._push_redis(entry)
            finally:
                self._queue.task_done()

    async def _push_redis(self, entry: dict[str, Any]) -> None:
        try:
            await self._redis.client.rpush(_QUEUE_KEY, json.dumps(entry, ensure_ascii=False, default=str))
        except Exception:  # noqa: BLE001 - 最后兜底失败必须告警
            logger.exception("审计持久队列不可用，条目丢失风险 action=%s", entry.get("action"))

    async def _persist_fallback(
        self,
        tenant_id: UUID,
        action: str,
        target: str,
        before: dict[str, Any] | None,
        after: dict[str, Any] | None,
        result: str,
    ) -> None:
        await self._push_redis(
            {
                "tenant_id": str(tenant_id),
                "actor": "system",
                "action": action,
                "target": target,
                "result": result,
                "before": before,
                "after": after,
            }
        )
