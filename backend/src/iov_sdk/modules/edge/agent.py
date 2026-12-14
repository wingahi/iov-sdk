"""edge-agent：本地归一、阈值告警、spool 补传与远程运维指标。

- 本地归一：复用映射引擎，补充单位换算与设备时间解析（秒/毫秒/微秒/纳秒、ISO 8601）。
- 阈值告警：按规则在本地判定，仅在进入/退出阈值时生成 ACTIVE/CLEARED 事件，
  状态持久化在 spool 中，重启后不会重复告警或丢失恢复事件。
- 断网补传：spool 按本地接收顺序 FIFO 补传，同一设备严格保序；eventId 去重。
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Awaitable, Callable
from uuid import UUID, uuid5

from iov_sdk.kernel import iso, utcnow, uuid7
from iov_sdk.modules.edge.spool import DiskSpool, SpoolEntry
from iov_sdk.modules.edge.units import convert_fields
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

_CLOCK_SKEW_CODE = "clock_skew"


@dataclass(frozen=True)
class ThresholdRule:
    field: str
    op: str
    threshold: float
    code: str
    level: str = "warning"
    message: str | None = None
    rule_id: str | None = None

    def identifier(self) -> str:
        return self.rule_id or f"{self.field}.{self.op}.{self.code}"


def normalize_timestamp(value: Any) -> datetime | None:
    """把设备时间统一为 UTC 毫秒精度；无法识别时返回 ``None``。"""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, (int, float)):
        magnitude = abs(float(value))
        if magnitude >= 1e17:  # 纳秒
            seconds = float(value) / 1e9
        elif magnitude >= 1e14:  # 微秒
            seconds = float(value) / 1e6
        elif magnitude >= 1e11:  # 毫秒
            seconds = float(value) / 1e3
        else:  # 秒
            seconds = float(value)
        try:
            parsed = datetime.fromtimestamp(seconds, tz=UTC)
        except (OverflowError, OSError, ValueError):
            return None
    elif isinstance(value, str):
        text = value.strip()
        if not text:
            return None
        try:
            parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            try:
                return normalize_timestamp(float(text))
            except ValueError:
                return None
    else:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


class EdgeAgent:
    def __init__(
        self,
        device_id: UUID,
        spool: DiskSpool,
        mapping: CompiledMapping,
        *,
        tenant_id: UUID | None = None,
        device_key: str | None = None,
        edge_id: str | None = None,
        model_spec: dict[str, Any] | None = None,
        model_version: str = "0.0.0",
        schema_version: str = "0.0.0",
        thresholds: list[ThresholdRule] | None = None,
        clock_skew_alarm_s: int = 300,
        device_ts_field: str = "deviceTs",
    ) -> None:
        self._device_id = device_id
        self._device_key = device_key
        self._tenant_id = tenant_id
        self._edge_id = edge_id
        self._spool = spool
        self._mapping = mapping
        self._model_spec = model_spec
        self._model_version = model_version
        self._schema_version = schema_version
        self._thresholds = thresholds or []
        self._clock_skew_alarm_s = clock_skew_alarm_s
        self._device_ts_field = device_ts_field

    # ------------------------------------------------------------- ingest
    def ingest(
        self,
        raw: Any,
        *,
        event_type: str = "telemetry",
        event_key: str | None = None,
        device_ts: Any | None = None,
        units: dict[str, str] | None = None,
        event_id: UUID | None = None,
    ) -> dict[str, Any]:
        """本地归一 + 阈值判定，写入 spool；断网仍产出标准事件。"""
        result = apply_mapping(self._mapping, raw, self._model_spec)
        # 本地归一执行映射子集：报文未携带的可选源字段直接跳过，不影响其余字段。
        # 只有出现真实的类型/枚举/字典错误，或所有源字段都缺失时才拒绝本次归一。
        fatal = [error for error in result.errors if error.code != "MAP_RULE_MISSING"]
        if fatal or (result.errors and not result.values):
            raise ValueError(
                "; ".join(f"{error.code}:{error.message}" for error in (fatal or result.errors))
            )

        target_units = self._target_units(result.units)
        values, conversions = convert_fields(
            result.values,
            target_units=target_units,
            source_units={
                field: unit for field, unit in (units or {}).items() if unit
            },
        )
        received_at = utcnow()
        device_time = self._resolve_device_ts(device_ts, raw, received_at)
        skew_seconds = (device_time - received_at).total_seconds()
        event_key = event_key or self._mapping.mapping_key
        base_event_id = event_id or uuid7()

        # 同一 eventId 重放视为整批重复：不重复判定阈值、不推进告警状态，
        # 否则一次重放会把已 ACTIVE 的告警提前“清掉”，丢失后续真实恢复事件。
        if self._spool.contains(base_event_id):
            return {
                "stored": 0,
                "duplicates": 1,
                "failed": 0,
                "events": [],
                "units": target_units,
                "conversions": conversions,
                "device_ts": iso(device_time),
                "server_ts": iso(received_at),
                "skew_seconds": round(skew_seconds, 3),
            }

        events: list[dict[str, Any]] = []
        telemetry = self._envelope(
            event_id=base_event_id,
            event_type=event_type,
            event_key=event_key,
            level="info",
            device_ts=device_time,
            received_at=received_at,
            payload=values,
            units=target_units,
        )
        events.append(telemetry)
        events.extend(
            self._threshold_transitions(values, device_time, received_at, base_event_id)
        )
        events.extend(
            self._clock_skew_transition(skew_seconds, device_time, received_at, base_event_id)
        )

        stored = 0
        duplicates = 0
        failed = 0
        kept: list[dict[str, Any]] = []
        for event in events:
            if self._spool.contains(UUID(event["eventId"])):
                duplicates += 1
                continue
            ok = self._spool.enqueue(
                UUID(event["eventId"]),
                "alarm" if event["eventType"] == "alarm" else "telemetry",
                event,
                device_id=str(self._device_id),
                event_ts=normalize_timestamp(event.get("deviceTs")),
            )
            if not ok:
                duplicates += 1
                continue
            stored += 1
            kept.append(event)
        return {
            "stored": stored,
            "duplicates": duplicates,
            "failed": failed,
            "events": kept,
            "units": target_units,
            "conversions": conversions,
            "device_ts": iso(device_time),
            "server_ts": iso(received_at),
            "skew_seconds": round(skew_seconds, 3),
        }

    # ---------------------------------------------------------- thresholds
    def _threshold_transitions(
        self,
        values: dict[str, Any],
        device_time: datetime,
        received_at: datetime,
        base_event_id: UUID,
    ) -> list[dict[str, Any]]:
        events: list[dict[str, Any]] = []
        for rule in self._thresholds:
            if rule.field not in values:
                continue
            value = values[rule.field]
            op = _OPS.get(rule.op)
            if op is None:
                raise ValueError(f"未知阈值运算符: {rule.op}")
            try:
                triggered = bool(op(value, rule.threshold))
            except TypeError:
                continue
            state = self._spool.get_alarm_state(rule.identifier())
            active = bool(state and state["active"])
            if triggered:
                first_seen = (
                    normalize_timestamp(state["firstSeen"]) if state else None
                ) or device_time
                count = int(state["count"]) + 1 if state and active else 1
                if not active:
                    events.append(
                        self._alarm_event(
                            base_event_id,
                            rule,
                            state="ACTIVE",
                            value=value,
                            device_time=device_time,
                            received_at=received_at,
                            count=1,
                            first_seen=device_time,
                        )
                    )
                self._spool.set_alarm_state(
                    rule.identifier(),
                    active=True,
                    count=count,
                    first_seen=first_seen,
                    last_seen=device_time,
                    last_value=_as_number(value),
                )
            elif active:
                events.append(
                    self._alarm_event(
                        base_event_id,
                        rule,
                        state="CLEARED",
                        value=value,
                        device_time=device_time,
                        received_at=received_at,
                        count=int(state["count"]),
                        first_seen=normalize_timestamp(state["firstSeen"]),
                    )
                )
                self._spool.set_alarm_state(
                    rule.identifier(),
                    active=False,
                    count=int(state["count"]),
                    first_seen=normalize_timestamp(state["firstSeen"]),
                    last_seen=device_time,
                    last_value=_as_number(value),
                )
            elif state is not None:
                self._spool.set_alarm_state(
                    rule.identifier(),
                    active=False,
                    count=int(state["count"]),
                    first_seen=normalize_timestamp(state["firstSeen"]),
                    last_seen=device_time,
                    last_value=_as_number(value),
                )
        return events

    def _clock_skew_transition(
        self,
        skew_seconds: float,
        device_time: datetime,
        received_at: datetime,
        base_event_id: UUID,
    ) -> list[dict[str, Any]]:
        if self._clock_skew_alarm_s <= 0:
            return []
        exceeded = abs(skew_seconds) > self._clock_skew_alarm_s
        state = self._spool.get_alarm_state(_CLOCK_SKEW_CODE)
        active = bool(state and state["active"])
        if exceeded and not active:
            self._spool.set_alarm_state(
                _CLOCK_SKEW_CODE,
                active=True,
                count=1,
                first_seen=device_time,
                last_seen=device_time,
                last_value=round(skew_seconds, 3),
            )
            return [
                self._envelope(
                    event_id=uuid5(base_event_id, _CLOCK_SKEW_CODE),
                    event_type="alarm",
                    event_key=_CLOCK_SKEW_CODE,
                    level="warning",
                    device_ts=device_time,
                    received_at=received_at,
                    payload={
                        "skewSeconds": round(skew_seconds, 3),
                        "thresholdSeconds": self._clock_skew_alarm_s,
                        "alarmState": "ACTIVE",
                    },
                    alarm_state="ACTIVE",
                    threshold=float(self._clock_skew_alarm_s),
                    rule_id=_CLOCK_SKEW_CODE,
                )
            ]
        if not exceeded and active:
            self._spool.set_alarm_state(
                _CLOCK_SKEW_CODE,
                active=False,
                count=int(state["count"]),
                first_seen=normalize_timestamp(state["firstSeen"]),
                last_seen=device_time,
                last_value=round(skew_seconds, 3),
            )
            return [
                self._envelope(
                    event_id=uuid5(base_event_id, _CLOCK_SKEW_CODE),
                    event_type="alarm",
                    event_key=_CLOCK_SKEW_CODE,
                    level="info",
                    device_ts=device_time,
                    received_at=received_at,
                    payload={
                        "skewSeconds": round(skew_seconds, 3),
                        "thresholdSeconds": self._clock_skew_alarm_s,
                        "alarmState": "CLEARED",
                    },
                    alarm_state="CLEARED",
                    threshold=float(self._clock_skew_alarm_s),
                    rule_id=_CLOCK_SKEW_CODE,
                )
            ]
        if exceeded:
            self._spool.set_alarm_state(
                _CLOCK_SKEW_CODE,
                active=True,
                count=int(state["count"]) + 1 if state else 1,
                first_seen=normalize_timestamp(state["firstSeen"]) if state else device_time,
                last_seen=device_time,
                last_value=round(skew_seconds, 3),
            )
        return []

    # -------------------------------------------------------------- events
    def _envelope(
        self,
        *,
        event_id: UUID,
        event_type: str,
        event_key: str,
        level: str,
        device_ts: datetime,
        received_at: datetime,
        payload: dict[str, Any],
        units: dict[str, str | None] | None = None,
        alarm_state: str | None = None,
        threshold: float | None = None,
        rule_id: str | None = None,
        count: int | None = None,
        first_seen: datetime | None = None,
    ) -> dict[str, Any]:
        event = {
            "eventId": str(event_id),
            "tenantId": str(self._tenant_id) if self._tenant_id else None,
            "deviceId": str(self._device_id),
            "deviceKey": self._device_key or "",
            "edgeId": self._edge_id,
            "eventType": event_type,
            "eventKey": event_key,
            "level": level,
            "deviceTs": iso(device_ts),
            "serverTs": None,
            "queuedAt": iso(received_at),
            "modelId": self._mapping.model_id,
            "modelVersion": self._model_version,
            "mappingVersion": self._mapping.mapping_version,
            "schemaVersion": self._schema_version,
            "payload": payload,
            "units": {key: value for key, value in (units or {}).items() if value},
            "rawRef": "",
            "isCurrent": True,
        }
        if event_type == "alarm":
            event.update(
                {
                    "localAlarm": True,
                    "alarmState": alarm_state,
                    "ruleId": rule_id,
                    "threshold": threshold,
                    "count": count,
                    "firstSeen": iso(first_seen) if first_seen else None,
                }
            )
        return event

    def _alarm_event(
        self,
        base_event_id: UUID,
        rule: ThresholdRule,
        *,
        state: str,
        value: Any,
        device_time: datetime,
        received_at: datetime,
        count: int,
        first_seen: datetime | None,
    ) -> dict[str, Any]:
        return self._envelope(
            event_id=uuid5(base_event_id, f"alarm:{rule.identifier()}"),
            event_type="alarm",
            event_key=rule.code,
            level=rule.level if state == "ACTIVE" else "info",
            device_ts=device_time,
            received_at=received_at,
            payload={
                "alarmState": state,
                "value": value,
                "threshold": rule.threshold,
                "field": rule.field,
                "op": rule.op,
                "message": rule.message or rule.code,
                "count": count,
            },
            alarm_state=state,
            threshold=rule.threshold,
            rule_id=rule.identifier(),
            count=count,
            first_seen=first_seen,
        )

    # --------------------------------------------------------------- units
    def _target_units(self, mapping_units: dict[str, str]) -> dict[str, str | None]:
        units: dict[str, str | None] = {}
        for prop in (self._model_spec or {}).get("properties", []):
            units[str(prop.get("key"))] = prop.get("unit")
        units.update({key: value for key, value in mapping_units.items() if value})
        return units

    def _resolve_device_ts(
        self, device_ts: Any, raw: Any, fallback: datetime
    ) -> datetime:
        candidate = device_ts
        if candidate is None and isinstance(raw, dict):
            candidate = raw.get(self._device_ts_field)
        parsed = normalize_timestamp(candidate)
        if parsed is None and candidate not in (None, ""):
            raise ValueError(f"无法解析设备时间: {candidate!r}")
        return parsed or fallback

    # -------------------------------------------------------------- replay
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

    def pending(self, limit: int = 500) -> list[SpoolEntry]:
        return self._spool.peek(limit)

    def metrics(self) -> dict[str, Any]:
        stats = self._spool.stats()
        return {
            "deviceId": str(self._device_id),
            "edgeId": self._edge_id,
            "spoolCount": stats["count"],
            "spoolUsageRatio": stats["usageRatio"],
            "spoolOldestTs": stats["oldestTs"],
            "spoolMaxAttempts": stats["maxAttempts"],
            "reportedAt": datetime.now(UTC).isoformat(),
        }


def _as_number(value: Any) -> float | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    return float(value)
