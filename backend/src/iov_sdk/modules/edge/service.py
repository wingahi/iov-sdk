"""edge-service：边缘代理注册、本地归一/阈值告警入队、断网补传与状态查询。

平台侧只承担代理注册、阈值规则下发与补传落库；本地 spool 与告警状态保存在
边缘代理的磁盘上。补传按本地接收顺序 FIFO 写标准事件，eventId 由平台侧
ClickHouse 去重令牌兜底，spool 侧另存已投递墓碑避免重复入队。
"""

from __future__ import annotations

import hashlib
import json
import tempfile
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import (
    AuditRepository,
    DeviceRegistryRepository,
    EdgeAgentRepository,
    ModelDefinitionRepository,
)
from iov_sdk.kernel import utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.edge.agent import EdgeAgent, ThresholdRule, normalize_timestamp
from iov_sdk.modules.edge.spool import DiskSpool, SpoolEntry
from iov_sdk.modules.mapping.service import MappingService
from iov_sdk.modules.stream.event_service import EventService
from iov_sdk.settings import Settings


class EdgeService:
    def __init__(
        self,
        repo: EdgeAgentRepository,
        registry: DeviceRegistryRepository,
        models: ModelDefinitionRepository,
        mapping: MappingService,
        events: EventService,
        audit: AuditRepository,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._registry = registry
        self._models = models
        self._mapping = mapping
        self._events = events
        self._audit = audit
        self._settings = settings

    # ------------------------------------------------------------- registry
    async def upsert(
        self, tenant_id: UUID, edge_id: str, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        row = await self._repo.upsert(tenant_id, edge_id, payload)
        await self._repo.touch(tenant_id, edge_id, seen=True)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="edge.register",
            target=f"edge/{edge_id}",
            result="SUCCESS",
            security_critical=False,
            after={
                "status": row.get("status"),
                "thresholdRules": len(row.get("threshold_rules") or []),
            },
        )
        return row

    async def get(self, tenant_id: UUID, edge_id: str) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, edge_id)
        if row is None:
            raise AppError(
                ErrorCode.EDGE_NOT_FOUND, "边缘代理不存在", details={"edgeId": edge_id}
            )
        return row

    async def list(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list(tenant_id, cursor, limit)

    async def delete(self, tenant_id: UUID, edge_id: str, *, actor: str) -> None:
        await self.get(tenant_id, edge_id)
        await self._repo.delete(tenant_id, edge_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="edge.delete",
            target=f"edge/{edge_id}",
            result="SUCCESS",
            security_critical=True,
        )

    # --------------------------------------------------------------- ingest
    async def ingest(
        self,
        tenant_id: UUID,
        edge_id: str,
        payload: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        edge = await self.get(tenant_id, edge_id)
        if edge.get("status") == "DISABLED":
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "边缘代理已停用",
                details={"edgeId": edge_id, "status": edge.get("status")},
            )
        device_id = payload["device_id"]
        device = await self._registry.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND, "设备不存在", details={"deviceId": str(device_id)}
            )
        compiled = await self._mapping.compiled_for(
            tenant_id, mapping_id=device.get("mapping_id"), device_id=device_id
        )
        model = await self._models.get_version(tenant_id, compiled.model_id, None)
        model_spec = model["spec"] if model else None
        spool = self._open_spool(tenant_id, edge_id, edge)
        try:
            agent = EdgeAgent(
                device_id,
                spool,
                compiled,
                tenant_id=tenant_id,
                device_key=device["device_key"],
                edge_id=edge_id,
                model_spec=model_spec,
                model_version=model["model_version"] if model else "0.0.0",
                schema_version=model["schema_version"] if model else "0.0.0",
                thresholds=self._rules(edge.get("threshold_rules") or []),
                clock_skew_alarm_s=self._settings.edge_clock_skew_alarm_s,
            )
            try:
                result = agent.ingest(
                    payload["raw"],
                    event_type=payload["event_type"].value
                    if hasattr(payload["event_type"], "value")
                    else str(payload["event_type"]),
                    event_key=payload.get("event_key"),
                    device_ts=payload.get("device_ts"),
                    units=payload.get("units") or {},
                    event_id=payload.get("event_id"),
                )
            except ValueError as exc:
                raise AppError(
                    ErrorCode.MAP_TYPE_MISMATCH,
                    "边缘本地归一失败",
                    details={"reason": str(exc)},
                ) from exc
            result["metrics"] = agent.metrics()
        finally:
            spool.close()
        await self._repo.touch(tenant_id, edge_id, seen=True, ingest=True)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="edge.ingest",
            target=f"edge/{edge_id}",
            result="SUCCESS",
            security_critical=False,
            after={"deviceId": str(device_id), "stored": result["stored"],
                   "duplicates": result["duplicates"]},
        )
        result["edgeId"] = edge_id
        return result

    # ---------------------------------------------------------------- flush
    async def flush(
        self,
        tenant_id: UUID,
        edge_id: str,
        *,
        online: bool,
        batch: int,
        actor: str,
    ) -> dict[str, Any]:
        edge = await self.get(tenant_id, edge_id)
        spool = self._open_spool(tenant_id, edge_id, edge)
        try:
            pending = spool.peek(batch)
            if not online:
                return {
                    "sent": 0,
                    "remaining": spool.count(),
                    "offline": True,
                    "event_ids": [],
                    "ordered": True,
                }
            flush_started = utcnow()

            async def sender(entries: list[SpoolEntry]) -> None:
                for index, entry in enumerate(entries):
                    row = self._event_row(entry, tenant_id, flush_started, index)
                    await self._events.write_event(row)
                    if row["event_type"] == "alarm":
                        await self._report_alarm(tenant_id, entry.payload)

            sent = 0
            if pending:
                try:
                    await sender(pending)
                except Exception:
                    spool.mark_attempt([entry.event_id for entry in pending])
                    raise
                spool.ack([entry.event_id for entry in pending])
                sent = len(pending)
            remaining = spool.count()
        finally:
            spool.close()
        if sent:
            await self._repo.touch(tenant_id, edge_id, seen=True, flush=True)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="edge.flush",
            target=f"edge/{edge_id}",
            result="SUCCESS",
            security_critical=False,
            after={"sent": sent, "remaining": remaining, "online": online},
        )
        return {
            "sent": sent,
            "remaining": remaining,
            "offline": False,
            "event_ids": [str(entry.event_id) for entry in pending[:sent]],
            "ordered": True,
        }

    async def status(self, tenant_id: UUID, edge_id: str) -> dict[str, Any]:
        edge = await self.get(tenant_id, edge_id)
        spool = self._open_spool(tenant_id, edge_id, edge)
        try:
            stats = spool.stats()
        finally:
            spool.close()
        return {
            "edge_id": edge_id,
            "spool_count": stats["count"],
            "spool_usage_ratio": stats["usageRatio"],
            "spool_oldest_ts": _parse_dt(stats["oldestTs"]),
            "spool_max_attempts": stats["maxAttempts"],
            "by_priority": stats["byPriority"],
            "last_seen_at": edge.get("last_seen_at"),
            "last_ingest_at": edge.get("last_ingest_at"),
            "last_flush_at": edge.get("last_flush_at"),
        }

    # -------------------------------------------------------------- helpers
    def _open_spool(self, tenant_id: UUID, edge_id: str, edge: dict[str, Any]) -> DiskSpool:
        base = Path(self._settings.edge_spool_dir or Path(tempfile.gettempdir()) / "iov-edge")
        base.mkdir(parents=True, exist_ok=True)
        digest = hashlib.sha256(f"{tenant_id}:{edge_id}".encode("utf-8")).hexdigest()[:32]
        return DiskSpool(
            str(base / f"{digest}.db"),
            max_days=int(edge.get("spool_max_days") or self._settings.edge_spool_max_days),
            max_disk_ratio=float(
                edge.get("spool_max_disk_ratio") or self._settings.edge_spool_max_disk_ratio
            ),
            disk_path=str(base),
        )

    @staticmethod
    def _rules(rules: list[dict[str, Any]]) -> list[ThresholdRule]:
        parsed: list[ThresholdRule] = []
        for rule in rules:
            level = rule.get("level", "warning")
            parsed.append(
                ThresholdRule(
                    field=str(rule["field"]),
                    op=str(rule["op"]),
                    threshold=float(rule["threshold"]),
                    code=str(rule["code"]),
                    level=level.value if hasattr(level, "value") else str(level),
                    message=rule.get("message"),
                    rule_id=rule.get("rule_id") or rule.get("ruleId"),
                )
            )
        return parsed

    def _event_row(
        self,
        entry: SpoolEntry,
        tenant_id: UUID,
        flush_started: datetime,
        index: int,
    ) -> dict[str, Any]:
        payload = entry.payload
        server_ts = flush_started + timedelta(milliseconds=index)
        device_ts = normalize_timestamp(payload.get("deviceTs")) or entry.event_ts or server_ts
        return {
            "event_id": str(entry.event_id),
            "tenant_id": str(tenant_id),
            "device_id": str(payload["deviceId"]),
            "device_key": str(payload.get("deviceKey") or ""),
            "event_type": str(payload.get("eventType") or "telemetry"),
            "event_key": str(payload.get("eventKey") or ""),
            "level": str(payload.get("level") or "info"),
            "device_ts": device_ts,
            "server_ts": server_ts,
            "model_id": str(payload.get("modelId") or ""),
            "model_version": str(payload.get("modelVersion") or "0.0.0"),
            "mapping_version": str(payload.get("mappingVersion") or "0.0.0"),
            "schema_version": str(payload.get("schemaVersion") or "0.0.0"),
            "raw_code": str(payload.get("eventKey") or "")
            if payload.get("eventType") == "alarm"
            else "",
            "payload": json.dumps(payload.get("payload") or {}, ensure_ascii=False),
            "raw_ref": str(payload.get("rawRef") or ""),
            "replay_of": None,
            "ingest_version": int(server_ts.timestamp() * 1000) + index,
            "is_current": 1,
        }

    async def _report_alarm(self, tenant_id: UUID, payload: dict[str, Any]) -> None:
        device_id = UUID(str(payload["deviceId"]))
        code = str(payload.get("eventKey") or "edge.alarm")
        seen_at = normalize_timestamp(payload.get("deviceTs")) or utcnow()
        if payload.get("alarmState") == "CLEARED":
            await self._events.clear_alarm(tenant_id, device_id, code=code, cleared_at=seen_at)
            return
        await self._events.raise_alarm(
            tenant_id,
            device_id,
            code=code,
            level=str(payload.get("level") or "warning"),
            dedupe_key=f"{tenant_id}:{device_id}:{code}",
            dedupe_window_sec=self._settings.edge_alarm_dedupe_window_s,
            seen_at=seen_at,
        )


def _parse_dt(value: str | None) -> datetime | None:
    if not value:
        return None
    return normalize_timestamp(value)
