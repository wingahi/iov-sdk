"""stream-normalizer：消费原始报文、执行映射、写标准事件/告警（《05》§1.8）。

按 deviceId 分区保序；消费位点在写成功后提交（至少一次）；写 CH 使用
``insert_deduplication_token=eventId``，去重不依赖进程内状态。
"""

from __future__ import annotations

import asyncio
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from iov_sdk.contracts.common import AlertLevel, EventType
from iov_sdk.infra.redpanda import ALARM_TOPIC, RAW_TOPIC, STD_TOPIC, RedpandaProducer, build_consumer
from iov_sdk.infra.repo import DeviceRegistryRepository, ModelDefinitionRepository
from iov_sdk.kernel import iso, utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.mapping.compiler import compile_suppression, evaluate_suppression
from iov_sdk.modules.mapping.service import MappingService
from iov_sdk.modules.stream.event_service import EventService, dedupe_key
from iov_sdk.settings import Settings


class StreamNormalizer:
    def __init__(
        self,
        registry: DeviceRegistryRepository,
        models: ModelDefinitionRepository,
        mapping: MappingService,
        events: EventService,
        producer: RedpandaProducer,
        settings: Settings,
    ) -> None:
        self._registry = registry
        self._models = models
        self._mapping = mapping
        self._events = events
        self._producer = producer
        self._settings = settings

    async def normalize(self, message: dict[str, Any]) -> dict[str, Any] | None:
        tenant_id = _as_uuid(message.get("tenantId"))
        device_id = _as_uuid(message.get("deviceId"))
        raw_ref = str(message.get("rawRef") or "")
        raw_payload = message.get("payload") or {}
        if tenant_id is None or device_id is None:
            await self._events.record_dlq(
                tenant_id or UUID(int=0),
                device_id=device_id,
                raw_ref=raw_ref,
                reason="invalid_envelope",
                detail="tenantId/deviceId 缺失",
            )
            return None
        device = await self._registry.get_device(tenant_id, device_id)
        if device is None:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason="device_not_found",
                detail="设备不存在",
            )
            return None

        try:
            compiled = await self._mapping.compiled_for(
                tenant_id, mapping_id=device.get("mapping_id"), device_id=device_id
            )
        except AppError as exc:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=exc.code,
                detail=exc.message,
            )
            return None

        model = await self._models.get_version(tenant_id, compiled.model_id, None)
        model_spec = model["spec"] if model else None
        result, errors = self._mapping.apply(compiled, raw_payload, model_spec)

        if result.pending:
            await self._mapping.record_pending(
                tenant_id, mapping_id=device.get("mapping_id"), device_id=device_id, entries=result.pending
            )
        if errors:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=errors[0].code,
                detail=json.dumps([error.__dict__ for error in errors], ensure_ascii=False),
            )
            return None

        event_type = str(message.get("eventType") or "telemetry")
        event_key = str(message.get("eventKey") or compiled.mapping_key)
        level = str(message.get("level") or "info")
        if event_type not in {item.value for item in EventType}:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                detail=f"未知 eventType: {event_type}",
            )
            return None
        if level not in {item.value for item in AlertLevel}:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                detail=f"未知 level: {level}",
            )
            return None
        device_ts = _parse_dt(message.get("deviceTs")) or utcnow()
        server_ts = utcnow()
        envelope = {
            "event_id": uuid7(),
            "tenant_id": tenant_id,
            "device_id": device_id,
            "device_key": device["device_key"],
            "event_type": event_type,
            "event_key": event_key,
            "level": level,
            "device_ts": device_ts,
            "server_ts": server_ts,
            "model_id": compiled.model_id,
            "model_version": model["model_version"] if model else "0.0.0",
            "mapping_version": compiled.mapping_version,
            "schema_version": model["schema_version"] if model else "0.0.0",
            "raw_code": str(message.get("rawCode") or ""),
            "payload": result.values,
            "raw_ref": raw_ref,
            "replay_of": message.get("replayOf"),
            "is_current": 1,
            "ingest_version": int(server_ts.timestamp() * 1000),
        }
        await self._events.write_event(envelope)
        await self._producer.publish(STD_TOPIC, _jsonable(envelope), key=str(device_id))

        if event_type == "alarm":
            await self._handle_alarm(tenant_id, device_id, event_key, level, envelope, model_spec)
        await self._events.dispatch(envelope)
        return envelope

    async def _handle_alarm(
        self,
        tenant_id: UUID,
        device_id: UUID,
        event_key: str,
        level: str,
        envelope: dict[str, Any],
        model_spec: dict[str, Any] | None,
    ) -> None:
        dedupe_window = 300
        suppressed_by: str | None = None
        if model_spec:
            for event in model_spec.get("events", []):
                if event.get("key") != event_key:
                    continue
                dedupe_window = int(event.get("dedupeWindowSec", 300))
                expr = event.get("suppressExpr") or "false"
                if expr.strip().lower() not in ("false", ""):
                    try:
                        tree = compile_suppression(expr)
                        if evaluate_suppression(tree, envelope["payload"]):
                            suppressed_by = "suppressExpr"
                    except (AppError, TypeError, ValueError):
                        suppressed_by = "suppressExprError"
                break
        alarm = await self._events.raise_alarm(
            tenant_id,
            device_id,
            code=event_key,
            level=level,
            dedupe_key=dedupe_key(tenant_id, device_id, event_key),
            dedupe_window_sec=dedupe_window,
            seen_at=envelope["server_ts"],
            suppressed_by=suppressed_by,
        )
        await self._producer.publish(ALARM_TOPIC, _jsonable(alarm), key=str(device_id))

    async def run(self, stop_event: asyncio.Event) -> None:
        consumer = build_consumer(self._settings, RAW_TOPIC, "iov-normalizer")
        await consumer.start()
        try:
            while not stop_event.is_set():
                batches = await consumer.getmany(timeout_ms=1000, max_records=500)
                for _, messages in batches.items():
                    for message in messages:
                        try:
                            payload = json.loads(message.value.decode("utf-8"))
                            await self.normalize(payload)
                        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
                            await self._events.record_dlq(
                                UUID(int=0),
                                device_id=None,
                                raw_ref="",
                                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                                detail=str(exc),
                            )
                    await consumer.commit()
        finally:
            await consumer.stop()


def _as_uuid(value: Any) -> UUID | None:
    if isinstance(value, UUID):
        return value
    if not value:
        return None
    try:
        return UUID(str(value))
    except ValueError:
        return None


def _parse_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_jsonable(item) for item in value]
    if isinstance(value, datetime):
        return iso(value)
    if isinstance(value, UUID):
        return str(value)
    return value
