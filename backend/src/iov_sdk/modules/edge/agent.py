"""edge-agent：本地归一、阈值告警、spool 补传与远程运维指标。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Awaitable, Callable
from uuid import UUID

from iov_sdk.kernel import utcnow, uuid7
from iov_sdk.modules.edge.spool import DiskSpool, SpoolEntry
from iov_sdk.modules.mapping.compiler import CompiledMapping
from iov_sdk.modules.mapping.engine import apply_mapping

logger = logging.getLogger("iov.edge")

_OPS: dict[str, Callable[[Any, Any], bool]] = {
    "gt": lambda a, b: a > b,
    "ge": lambda a, b: a >= b,
    "lt": lambda a, b: a < b,
    "le": lambda a, b: a <= b,
    "eq": lambda a, b: a == b,
    "ne": lambda a, b: a != b,
}


@dataclass(frozen=True)
class ThresholdRule:
    field: str
    op: str
    threshold: float
    code: str
    level: str = "warning"


class EdgeAgent:
    def __init__(
        self,
        device_id: UUID,
        spool: DiskSpool,
        mapping: CompiledMapping,
        *,
        tenant_id: UUID | None = None,
        model_spec: dict[str, Any] | None = None,
        thresholds: list[ThresholdRule] | None = None,
    ) -> None:
        self._device_id = device_id
        self._tenant_id = tenant_id
        self._spool = spool
        self._mapping = mapping
        self._model_spec = model_spec
        self._thresholds = thresholds or []

    def ingest(self, raw: Any, *, event_type: str = "telemetry", event_key: str | None = None) -> dict[str, Any]:
        """本地归一 + 阈值判定，写入 spool；断网仍产出标准事件。"""
        result = apply_mapping(self._mapping, raw, self._model_spec)
        if not result.ok:
            raise ValueError(
                "; ".join(f"{error.code}:{error.message}" for error in result.errors)
            )
        events: list[dict[str, Any]] = []
        base = {
            "tenantId": str(self._tenant_id) if self._tenant_id else None,
            "deviceId": str(self._device_id),
            "eventType": event_type,
            "eventKey": event_key or self._mapping.mapping_key,
            "level": "info",
            "deviceTs": utcnow().isoformat(),
            "serverTs": None,
            "modelId": self._mapping.model_id,
            "mappingVersion": self._mapping.mapping_version,
            "payload": result.values,
            "rawRef": "",
        }
        events.append({**base, "eventId": str(uuid7())})
        for alarm in self._evaluate_thresholds(result.values):
            events.append(
                {
                    **base,
                    "eventId": str(uuid7()),
                    "eventType": "alarm",
                    "eventKey": alarm["code"],
                    "level": alarm["level"],
                    "payload": {**result.values, "threshold": alarm["threshold"]},
                    "localAlarm": True,
                }
            )
        stored: list[dict[str, Any]] = []
        for event in events:
            ok = self._spool.enqueue(
                UUID(event["eventId"]),
                "alarm" if event["eventType"] == "alarm" else "telemetry",
                event,
            )
            if not ok:
                logger.warning("spool 写入失败，按优先级丢弃 eventId=%s", event["eventId"])
                continue
            stored.append(event)
        return {"stored": len(stored), "events": stored, "units": result.units}

    def _evaluate_thresholds(self, values: dict[str, Any]) -> list[dict[str, Any]]:
        triggered: list[dict[str, Any]] = []
        for rule in self._thresholds:
            field = rule.field
            value = values.get(field)
            if value is None:
                continue
            op = _OPS.get(rule.op)
            if op is None:
                raise ValueError(f"未知阈值运算符: {rule.op}")
            try:
                if op(value, rule.threshold):
                    triggered.append(
                        {"code": rule.code, "level": rule.level, "threshold": rule.threshold}
                    )
            except TypeError:
                continue
        return triggered

    async def flush(
        self,
        sender: Callable[[list[SpoolEntry]], Awaitable[None]],
        *,
        batch: int = 500,
    ) -> int:
        entries = await asyncio.to_thread(self._spool.peek, batch)
        if not entries:
            return 0
        try:
            await sender(entries)
        except Exception:  # noqa: BLE001 - 发送失败保留 spool，下次重试
            await asyncio.to_thread(self._spool.mark_attempt, [entry.event_id for entry in entries])
            raise
        await asyncio.to_thread(self._spool.ack, [entry.event_id for entry in entries])
        return len(entries)

    async def run(
        self,
        stop_event: asyncio.Event,
        sender: Callable[[list[SpoolEntry]], Awaitable[None]],
        *,
        interval_s: float = 5.0,
    ) -> None:
        while not stop_event.is_set():
            try:
                await self.flush(sender)
            except Exception:  # noqa: BLE001 - 循环不能因单次失败退出
                logger.exception("边缘补传失败，保留队列重试")
            try:
                await asyncio.wait_for(stop_event.wait(), timeout=interval_s)
            except asyncio.TimeoutError:
                continue

    def metrics(self) -> dict[str, Any]:
        return {
            "deviceId": str(self._device_id),
            "spoolCount": self._spool.count(),
            "spoolUsageRatio": round(self._spool.usage_ratio(), 4),
            "reportedAt": datetime.now(UTC).isoformat(),
        }
