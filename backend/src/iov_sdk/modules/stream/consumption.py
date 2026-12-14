"""原始报文消费控制：运行时开关、租户级策略、消费监控（《05》§1.8/§1.10）。

- 运行时开关：管理接口启停 ``iov.raw`` 消费，无需重启后端；状态持久化在 Redis，
  重启后沿用最近一次显式设置，未设置时回落到 ``IOV_RUN_CONSUMERS`` 启动默认值。
- 租户级策略：``consume``（完整消费）/ ``retain``（仅落对象存储并产生
  ``raw_ingested``，不做映射与下发）/ ``skip``（直接跳过并提交位点）。
- 监控：消费就绪、lag、处理速率、错误率与失败计数，供 ``/readyz`` 与 ``/metrics`` 使用。
"""

from __future__ import annotations

import asyncio
import logging
import time
from datetime import datetime
from typing import Any
from uuid import UUID

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import TenantConsumptionPolicyRepository
from iov_sdk.kernel import iso, utcnow
from iov_sdk.modules.observability.metrics import METRICS
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.stream.consumption")

POLICY_CONSUME = "consume"
POLICY_RETAIN = "retain"
POLICY_SKIP = "skip"
POLICY_MODES = frozenset({POLICY_CONSUME, POLICY_RETAIN, POLICY_SKIP})

CONSUMER_STATE_KEY = "iov:raw:consumer:state"
RAW_STORED_KEY = "iov:raw:stored"
RAW_INGESTED_KEY = "iov:raw:ingested"


class TenantConsumptionPolicyService:
    """租户消费策略读写与进程内缓存。"""

    def __init__(
        self,
        repo: TenantConsumptionPolicyRepository,
        *,
        cache_ttl_s: int = 30,
    ) -> None:
        self._repo = repo
        self._ttl = max(0, int(cache_ttl_s))
        self._cache: dict[UUID, tuple[float, str]] = {}

    async def mode_for(self, tenant_id: UUID) -> str:
        now = time.monotonic()
        cached = self._cache.get(tenant_id)
        if cached is not None and cached[0] > now:
            return cached[1]
        try:
            row = await self._repo.get(tenant_id)
            mode = str((row or {}).get("mode") or POLICY_CONSUME)
        except Exception:  # noqa: BLE001 - 策略读取失败不阻断主链路，按默认消费
            logger.warning("读取租户消费策略失败，回退 consume tenant=%s", tenant_id, exc_info=True)
            return POLICY_CONSUME
        if mode not in POLICY_MODES:
            mode = POLICY_CONSUME
        self._cache[tenant_id] = (now + self._ttl, mode)
        return mode

    async def get(self, tenant_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id)
        if row is None:
            return {
                "tenant_id": tenant_id,
                "mode": POLICY_CONSUME,
                "updated_by": "",
                "updated_at": None,
            }
        return row

    async def set_mode(
        self, tenant_id: UUID, *, mode: str, actor: str
    ) -> dict[str, Any]:
        if mode not in POLICY_MODES:
            raise ValueError(f"未知消费模式: {mode}")
        row = await self._repo.upsert(tenant_id, mode=mode, actor=actor)
        self._cache[tenant_id] = (time.monotonic() + self._ttl, mode)
        return row

    def invalidate(self, tenant_id: UUID) -> None:
        self._cache.pop(tenant_id, None)


class ConsumerMonitor:
    """单进程消费者运行态与计数；只由消费者事件循环写入。"""

    def __init__(self) -> None:
        self.processed = 0
        self.failed = 0
        self.skipped = 0
        self.retained = 0
        self.raw_stored = 0
        self.raw_ingested = 0
        self.ready = False
        self.lag = 0
        self.rate = 0.0
        self.last_error: str | None = None
        self.last_error_at: datetime | None = None
        self.last_message_at: datetime | None = None
        self._rate_ts = time.monotonic()
        self._rate_base = 0

    def record_processed(self) -> None:
        self.processed += 1
        self.last_message_at = utcnow()
        METRICS.observe_raw_processed()

    def record_failed(self, reason: str) -> None:
        self.failed += 1
        self.last_error = reason
        self.last_error_at = utcnow()
        self.last_message_at = self.last_error_at
        METRICS.observe_raw_failed(reason)

    def record_skipped(self, mode: str) -> None:
        self.skipped += 1
        self.last_message_at = utcnow()
        METRICS.observe_raw_skipped(mode)

    def record_retained(self) -> None:
        self.retained += 1
        self.last_message_at = utcnow()

    def record_raw_stored(self) -> None:
        self.raw_stored += 1
        METRICS.observe_raw_stored(True)

    def record_raw_store_failed(self) -> None:
        # 落存失败不改变消费语义：只计数并告警，rawRef 保留原值。
        METRICS.observe_raw_stored(False)

    def record_raw_ingested(self) -> None:
        self.raw_ingested += 1
        METRICS.observe_raw_ingested()

    def set_runtime(self, *, ready: bool, lag: int) -> None:
        self.ready = ready
        self.lag = max(0, int(lag))
        self.tick_rate()

    def reset_runtime(self) -> None:
        self.ready = False
        self.lag = 0
        self.rate = 0.0
        METRICS.update_raw_consumer(
            running=False, ready=False, lag=0, rate=0.0, error_ratio=self.error_rate()
        )

    def tick_rate(self) -> None:
        now = time.monotonic()
        consumed = self.processed + self.failed + self.skipped + self.retained
        elapsed = now - self._rate_ts
        if elapsed >= 1.0:
            self.rate = max(0.0, (consumed - self._rate_base) / elapsed)
            self._rate_ts = now
            self._rate_base = consumed

    def error_rate(self) -> float:
        total = self.processed + self.failed + self.skipped + self.retained
        return (self.failed / total) if total else 0.0

    def snapshot(self) -> dict[str, Any]:
        self.tick_rate()
        return {
            "processed": self.processed,
            "failed": self.failed,
            "skipped": self.skipped,
            "retained": self.retained,
            "raw_stored": self.raw_stored,
            "raw_ingested": self.raw_ingested,
            "lag": self.lag,
            "ready": self.ready,
            "processing_rate": round(self.rate, 3),
            "error_rate": round(self.error_rate(), 4),
            "last_error": self.last_error,
            "last_error_at": self.last_error_at,
            "last_message_at": self.last_message_at,
        }


class RawConsumerController:
    """运行时消费者控制器：启动/停止任务、状态查询与持久化。"""

    def __init__(
        self,
        normalizer: Any,
        settings: Settings,
        redis: RedisStore,
        monitor: ConsumerMonitor,
    ) -> None:
        self._normalizer = normalizer
        self._settings = settings
        self._redis = redis
        self._monitor = monitor
        self._lock = asyncio.Lock()
        self._enabled = False
        self._started_at: datetime | None = None
        self._state_updated_by = ""
        self._state_updated_at: datetime | None = None
        self._task: asyncio.Task[Any] | None = None
        self._stop_event: asyncio.Event | None = None

    # ------------------------------------------------------------- lifecycle
    async def restore(self) -> bool:
        """后端启动时恢复最近一次显式开关；未设置时使用启动默认值。"""
        enabled = bool(self._settings.run_consumers)
        updated_by = "settings"
        updated_at: datetime | None = None
        try:
            state = await self._redis.get_json(CONSUMER_STATE_KEY)
        except Exception:  # noqa: BLE001 - Redis 不可用时仍按启动默认值
            logger.warning("读取原始报文消费开关失败，使用启动默认值", exc_info=True)
            state = None
        if isinstance(state, dict):
            enabled = bool(state.get("enabled"))
            updated_by = str(state.get("updatedBy") or "")
            updated_at = _parse_dt(state.get("updatedAt"))
        self._state_updated_by = updated_by
        self._state_updated_at = updated_at
        if enabled:
            await self._start_task()
        return enabled

    async def start(self, *, actor: str = "system", persist: bool = True) -> bool:
        changed = await self._start_task()
        if persist:
            await self._persist_state(True, actor)
        return changed

    async def stop(self, *, actor: str = "system", persist: bool = True) -> bool:
        async with self._lock:
            was_enabled = self._enabled or (
                self._task is not None and not self._task.done()
            )
            self._enabled = False
            if self._stop_event is not None:
                self._stop_event.set()
            task = self._task
        if task is not None:
            try:
                await asyncio.wait_for(task, timeout=15)
            except (asyncio.TimeoutError, asyncio.CancelledError):
                task.cancel()
                try:
                    await task
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass
            except Exception:  # noqa: BLE001 - 任务已异常退出，停止流程仍需完成
                pass
        self._monitor.reset_runtime()
        if persist:
            await self._persist_state(False, actor)
        return was_enabled

    async def shutdown(self) -> None:
        await self.stop(actor="shutdown", persist=False)

    async def _start_task(self) -> bool:
        async with self._lock:
            if self._task is not None and not self._task.done():
                self._enabled = True
                return False
            self._stop_event = asyncio.Event()
            self._enabled = True
            self._started_at = utcnow()
            self._monitor.reset_runtime()
            self._task = asyncio.create_task(
                self._supervise(self._stop_event), name="normalizer"
            )
            logger.info("原始报文消费者已启动")
            return True

    async def _supervise(self, stop_event: asyncio.Event) -> None:
        """消费者异常退出时按退避重启，避免单次 Broker 抖动导致任务永久消失。"""
        backoff = max(0.1, float(self._settings.raw_consumer_restart_backoff_s))
        max_backoff = max(backoff, float(self._settings.raw_consumer_restart_backoff_max_s))
        while not stop_event.is_set():
            try:
                await self._normalizer.run(stop_event)
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 记录后按退避重试
                logger.exception("原始报文消费者异常退出，将按退避重启")
                self._monitor.record_failed(f"consumer_crashed:{type(exc).__name__}")
                try:
                    await asyncio.wait_for(stop_event.wait(), timeout=backoff)
                    return
                except asyncio.TimeoutError:
                    pass
                backoff = min(backoff * 2, max_backoff)

    async def _persist_state(self, enabled: bool, actor: str) -> None:
        updated_at = utcnow()
        self._state_updated_by = actor
        self._state_updated_at = updated_at
        try:
            await self._redis.set_json(
                CONSUMER_STATE_KEY,
                {"enabled": enabled, "updatedBy": actor, "updatedAt": iso(updated_at)},
            )
        except Exception:  # noqa: BLE001 - 状态持久化失败不阻断本地启停
            logger.warning("持久化原始报文消费开关失败", exc_info=True)

    # ---------------------------------------------------------------- status
    def status(self) -> dict[str, Any]:
        running = bool(
            self._enabled and self._task is not None and not self._task.done()
        )
        snapshot = self._monitor.snapshot()
        METRICS.update_raw_consumer(
            running=running,
            ready=bool(snapshot["ready"]),
            lag=int(snapshot["lag"]),
            rate=float(snapshot["processing_rate"]),
            error_ratio=float(snapshot["error_rate"]),
        )
        return {
            "enabled": self._enabled,
            "running": running,
            "default_enabled": self._settings.run_consumers,
            "started_at": self._started_at,
            "updated_by": self._state_updated_by,
            "updated_at": self._state_updated_at,
            **snapshot,
        }


def _parse_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value
    if not value:
        return None
    from datetime import UTC

    try:
        parsed = datetime.fromisoformat(str(value).replace("Z", "+00:00"))
        return parsed if parsed.tzinfo else parsed.replace(tzinfo=UTC)
    except ValueError:
        return None
