"""stream-normalizer：消费原始报文、执行映射、写标准事件/告警（《05》§1.8）。

按 deviceId 分区保序；消费位点在写成功后提交（至少一次）；写 CH 使用
``insert_deduplication_token=eventId``，去重不依赖进程内状态。

消费链路同时承担《05》§1.10 的原始报文留存：按 S3 配置真实写入对象存储，
生成可回溯 ``rawRef``，并产生幂等的 ``raw_ingested`` 事件。租户级策略
（consume/retain/skip）与运行时开关由 ``modules/stream/consumption.py`` 提供。
"""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from iov_sdk.contracts.common import AlertLevel, EventType
from iov_sdk.infra.objectstore import ObjectStore
from iov_sdk.infra.redpanda import ALARM_TOPIC, RAW_TOPIC, STD_TOPIC, RedpandaProducer, build_consumer
from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import DeviceRegistryRepository, ModelDefinitionRepository
from iov_sdk.kernel import iso, utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.mapping.compiler import compile_suppression, evaluate_suppression
from iov_sdk.modules.mapping.service import MappingService
from iov_sdk.modules.stream.channels import NorthboundChannelHub
from iov_sdk.modules.stream.consumption import (
    POLICY_CONSUME,
    POLICY_RETAIN,
    POLICY_SKIP,
    RAW_INGESTED_KEY,
    RAW_STORED_KEY,
    ConsumerMonitor,
    TenantConsumptionPolicyService,
)
from iov_sdk.modules.stream.event_service import EventService, dedupe_key
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.stream.normalizer")


class StreamNormalizer:
    def __init__(
        self,
        registry: DeviceRegistryRepository,
        models: ModelDefinitionRepository,
        mapping: MappingService,
        events: EventService,
        producer: RedpandaProducer,
        settings: Settings,
        channels: NorthboundChannelHub | None = None,
        *,
        store: ObjectStore | None = None,
        redis: RedisStore | None = None,
        policies: TenantConsumptionPolicyService | None = None,
        monitor: ConsumerMonitor | None = None,
    ) -> None:
        self._registry = registry
        self._models = models
        self._mapping = mapping
        self._events = events
        self._producer = producer
        self._settings = settings
        self._channels = channels
        self._store = store
        self._redis = redis
        self._policies = policies
        self._monitor = monitor or ConsumerMonitor()

    async def normalize(self, message: dict[str, Any]) -> dict[str, Any] | None:
        tenant_id = _as_uuid(message.get("tenantId"))
        device_id = _as_uuid(message.get("deviceId"))
        raw_ref = str(message.get("rawRef") or "")
        raw_payload = message.get("payload") or {}
        if tenant_id is None or device_id is None:
            await self._fail(
                UUID(int=0),
                device_id=device_id,
                raw_ref=raw_ref,
                reason="invalid_envelope",
                detail="tenantId/deviceId 缺失",
            )
            return None

        mode = POLICY_CONSUME
        if self._policies is not None:
            mode = await self._policies.mode_for(tenant_id)
        if mode == POLICY_SKIP:
            # 跳过：不落对象存储、不产生任何事件，消费位点照常提交。
            self._monitor.record_skipped(mode)
            return None

        device = await self._registry.get_device(tenant_id, device_id)
        source_event_id = _as_uuid(message.get("eventId")) or uuid7()
        server_ts = utcnow()
        raw_ref, raw_size = await self._persist_raw(
            tenant_id,
            device_id,
            source_event_id,
            message,
            fallback=raw_ref,
        )
        await self._emit_raw_ingested(
            tenant_id,
            device_id,
            source_event_id,
            raw_ref,
            device=device,
            device_ts=_parse_dt(message.get("deviceTs")) or server_ts,
            server_ts=server_ts,
            size=raw_size,
        )
        if mode == POLICY_RETAIN:
            # 留存：原始报文已入库并产生 raw_ingested，不进入映射与下游下发。
            self._monitor.record_retained()
            return None

        if device is None:
            await self._fail(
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
            await self._fail(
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
            await self._fail(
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
            await self._fail(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                detail=f"未知 eventType: {event_type}",
            )
            return None
        if level not in {item.value for item in AlertLevel}:
            await self._fail(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                detail=f"未知 level: {level}",
            )
            return None
        device_ts = _parse_dt(message.get("deviceTs")) or server_ts
        envelope = {
            # 直连接入携带客户端 eventId 时以其为幂等键；网关通道沿用平台生成
            "event_id": source_event_id,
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
        if self._channels is not None:
            await self._channels.publish(envelope)

        if event_type == "alarm":
            await self._handle_alarm(tenant_id, device_id, event_key, level, envelope, model_spec)
        await self._events.dispatch(envelope)
        self._monitor.record_processed()
        return envelope

    # -------------------------------------------------------------- raw store
    async def _persist_raw(
        self,
        tenant_id: UUID,
        device_id: UUID,
        event_id: UUID,
        message: dict[str, Any],
        *,
        fallback: str = "",
    ) -> tuple[str, int]:
        """写入原始报文对象存储并返回可回溯 ``rawRef``；重复投递不重复写。"""
        if self._store is None:
            return fallback, 0
        bucket = self._settings.s3_bucket_raw
        if not bucket:
            return fallback, 0
        when = utcnow()
        key = raw_object_key(self._settings, tenant_id, device_id, event_id, when)
        ref = f"s3://{bucket}/{key}"
        body = json.dumps(message, ensure_ascii=False, sort_keys=True, default=str).encode("utf-8")
        marker = f"{RAW_STORED_KEY}:{tenant_id}:{event_id}"
        if self._redis is not None:
            try:
                if await self._redis.get_str(marker):
                    return ref, len(body)
            except Exception:  # noqa: BLE001 - 标记不可用时依赖同 key 覆盖写
                logger.warning("读取原始报文落盘标记失败 rawRef=%s", ref, exc_info=True)
        try:
            await self._store.put_bytes(bucket, key, body, content_type="application/json")
        except Exception:  # noqa: BLE001 - 落存失败不改变消费语义，保留传入 rawRef
            self._monitor.record_raw_store_failed()
            logger.warning("原始报文写入对象存储失败 rawRef=%s，保留原 rawRef", ref, exc_info=True)
            return fallback, 0
        self._monitor.record_raw_stored()
        if self._redis is not None:
            try:
                await self._redis.set_str(
                    marker, ref, ttl_s=max(60, self._settings.raw_store_marker_ttl_s)
                )
            except Exception:  # noqa: BLE001
                logger.warning("写入原始报文落盘标记失败 rawRef=%s", ref, exc_info=True)
        return ref, len(body)

    async def _emit_raw_ingested(
        self,
        tenant_id: UUID,
        device_id: UUID,
        source_event_id: UUID,
        raw_ref: str,
        *,
        device: dict[str, Any] | None,
        device_ts: datetime,
        server_ts: datetime,
        size: int,
    ) -> None:
        if not raw_ref:
            return
        event_id = raw_ingested_event_id(tenant_id, device_id, source_event_id)
        marker = f"{RAW_INGESTED_KEY}:{tenant_id}:{source_event_id}"
        if self._redis is not None:
            try:
                if await self._redis.get_str(marker):
                    return
            except Exception:  # noqa: BLE001 - 标记不可用时依赖 CH 去重令牌
                logger.warning("读取 raw_ingested 标记失败 eventId=%s", event_id, exc_info=True)
        envelope = {
            "event_id": event_id,
            "tenant_id": tenant_id,
            "device_id": device_id,
            "device_key": str((device or {}).get("device_key") or ""),
            "event_type": EventType.RAW_INGESTED.value,
            "event_key": "raw.ingested",
            "level": "info",
            "device_ts": device_ts,
            "server_ts": server_ts,
            "model_id": str((device or {}).get("model_id") or ""),
            "model_version": "0.0.0",
            "mapping_version": "0.0.0",
            "schema_version": "0.0.0",
            "raw_code": "",
            "payload": {
                "rawRef": raw_ref,
                "sourceEventId": str(source_event_id),
                "sizeBytes": max(0, int(size)),
            },
            "raw_ref": raw_ref,
            "replay_of": None,
            "is_current": 1,
            "ingest_version": int(server_ts.timestamp() * 1000),
        }
        await self._events.write_event(envelope)
        await self._producer.publish(STD_TOPIC, _jsonable(envelope), key=str(device_id))
        self._monitor.record_raw_ingested()
        if self._redis is not None:
            try:
                await self._redis.set_str(
                    marker, str(event_id), ttl_s=max(60, self._settings.raw_store_marker_ttl_s)
                )
            except Exception:  # noqa: BLE001
                logger.warning("写入 raw_ingested 标记失败 eventId=%s", event_id, exc_info=True)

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

    async def _fail(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID | None,
        raw_ref: str,
        reason: str,
        detail: str,
    ) -> None:
        self._monitor.record_failed(reason)
        try:
            await self._events.record_dlq(
                tenant_id,
                device_id=device_id,
                raw_ref=raw_ref,
                reason=reason,
                detail=detail,
            )
        except Exception:  # noqa: BLE001 - DLQ 不可用不阻断消费循环
            logger.exception("写入 event_dlq 失败 reason=%s", reason)

    async def run(self, stop_event: Any) -> None:
        consumer = build_consumer(self._settings, RAW_TOPIC, "iov-normalizer")
        await consumer.start()
        try:
            while not stop_event.is_set():
                batches = await consumer.getmany(timeout_ms=1000, max_records=500)
                for _, messages in batches.items():
                    for message in messages:
                        await self._process_message(message)
                await consumer.commit()
                await self._update_consumer_state(consumer)
        finally:
            self._monitor.reset_runtime()
            await consumer.stop()

    async def _process_message(self, message: Any) -> None:
        try:
            payload = json.loads(message.value.decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError) as exc:
            await self._fail(
                UUID(int=0),
                device_id=None,
                raw_ref="",
                reason=ErrorCode.EVT_SCHEMA_INVALID.value,
                detail=str(exc),
            )
            return
        try:
            await self.normalize(payload)
        except Exception as exc:  # noqa: BLE001 - 单条异常不得终止消费任务
            logger.exception("原始报文处理异常")
            await self._fail(
                _as_uuid(payload.get("tenantId")) or UUID(int=0),
                device_id=_as_uuid(payload.get("deviceId")),
                raw_ref=str(payload.get("rawRef") or ""),
                reason="processing_failed",
                detail=str(exc),
            )

    async def _update_consumer_state(self, consumer: Any) -> None:
        assignment = consumer.assignment()
        lag = 0
        try:
            if assignment:
                end_offsets = await consumer.end_offsets(list(assignment))
                for partition in assignment:
                    position = consumer.position(partition)
                    if position is None:
                        continue
                    lag += max(0, int(end_offsets.get(partition, position)) - int(position))
        except Exception:  # noqa: BLE001 - 位点查询失败不影响消费
            logger.debug("读取消费者位点失败", exc_info=True)
        self._monitor.set_runtime(ready=bool(assignment), lag=lag)


def raw_object_key(
    settings: Settings,
    tenant_id: UUID,
    device_id: UUID,
    event_id: UUID,
    when: datetime,
) -> str:
    """原始报文对象键：cell/年/月/日/时/租户/设备/事件，便于按清单对账。"""
    cell = settings.cell_id or "cell"
    return (
        f"raw/{cell}/{when:%Y/%m/%d/%H}/{tenant_id}/{device_id}/{event_id}.json"
    )


def raw_ingested_event_id(
    tenant_id: UUID, device_id: UUID, source_event_id: UUID
) -> UUID:
    """raw_ingested 事件幂等键：同一原始报文重复投递得到同一事件 ID。"""
    return uuid5(
        NAMESPACE_URL,
        f"iov-raw-ingested:{tenant_id}:{device_id}:{source_event_id}",
    )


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
