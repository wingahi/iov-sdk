"""event-service：标准事件、告警、订阅与 DLQ（《05》§1.9）。

告警恢复必须落 CLEARED；抑制/去重结果写审计。订阅至少一次，订阅端幂等。
Webhook 出网做 SSRF 防护（拒绝私网/保留地址），失败重试并可选死信。
"""

from __future__ import annotations

import asyncio
import hashlib
import hmac
import ipaddress
import json
import logging
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import httpx

from iov_sdk.infra.clickhouse import ClickHouseClient
from iov_sdk.infra.repo import (
    AuditRepository,
    DeviceRegistryRepository,
    EventDlqReplayRepository,
    SubscriptionRepository,
)
from iov_sdk.kernel import (
    decode_cursor,
    encode_cursor,
    iso,
    parse_cursor_time,
    utcnow,
    uuid7,
)
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.stream.northbound import NorthboundMqttPublisher

logger = logging.getLogger("iov.event.dlq")

DELIVERY_FAILURE_REASON = "subscription_delivery_failed"


def _q(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _ch_dt(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


_DLQ_COLUMNS = (
    "dlq_id, tenant_id, device_id, subscription_id, event_id, target_type, raw_ref, "
    "reason, detail, retry_count, max_retry, status, replay_count, replayed_at, ts"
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


class EventService:
    def __init__(
        self,
        clickhouse: ClickHouseClient,
        subscriptions: SubscriptionRepository,
        audit: AuditRepository,
        registry: DeviceRegistryRepository,
        mqtt: NorthboundMqttPublisher,
        *,
        webhook_timeout_s: float = 5.0,
        mqtt_max_attempts: int = 3,
        mqtt_retry_backoff_s: float = 0.5,
        webhook_max_attempts: int = 3,
        webhook_retry_backoff_s: float = 0.5,
        dlq_replays: EventDlqReplayRepository | None = None,
        dlq_replay_batch_limit: int = 100,
    ) -> None:
        self._ch = clickhouse
        self._subs = subscriptions
        self._audit = audit
        self._registry = registry
        self._mqtt = mqtt
        self._webhook_timeout_s = webhook_timeout_s
        self._mqtt_max_attempts = max(1, int(mqtt_max_attempts))
        self._mqtt_retry_backoff_s = max(0.0, float(mqtt_retry_backoff_s))
        self._webhook_max_attempts = max(1, int(webhook_max_attempts))
        self._webhook_retry_backoff_s = max(0.0, float(webhook_retry_backoff_s))
        self._dlq_replays = dlq_replays
        self._dlq_replay_batch_limit = max(1, int(dlq_replay_batch_limit))

    async def close(self) -> None:
        await self._mqtt.close()

    # --------------------------------------------------------------- events
    async def write_event(self, envelope: dict[str, Any]) -> None:
        await self._ch.insert("event", [envelope], dedup_token=str(envelope["event_id"]))

    async def list_events(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID | None,
        event_type: str | None,
        from_time: datetime | None,
        to_time: datetime | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        clauses = [f"tenant_id = {_q(tenant_id)}", "is_current = 1"]
        if device_id:
            clauses.append(f"device_id = {_q(device_id)}")
        if event_type:
            clauses.append(f"event_type = {_q(event_type)}")
        if from_time:
            clauses.append(f"server_ts >= {_q(_ch_dt(from_time))}")
        if to_time:
            clauses.append(f"server_ts <= {_q(_ch_dt(to_time))}")
        sql = (
            "SELECT event_id, tenant_id, device_id, device_key, event_type, event_key, level, "
            "device_ts, server_ts, model_id, model_version, mapping_version, schema_version, "
            "raw_code, payload, raw_ref, replay_of, is_current "
            "FROM event FINAL WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY server_ts DESC LIMIT {int(limit)}"
        )
        rows = await self._ch.query(sql)
        return [_decode_event(row) for row in rows]

    async def record_dlq(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID | None,
        raw_ref: str,
        reason: str,
        detail: str,
        retry_count: int = 0,
        max_retry: int = 0,
        subscription_id: UUID | None = None,
        event_id: UUID | None = None,
        target_type: str = "",
        status: str = "PENDING",
    ) -> UUID:
        dlq_id = uuid7()
        await self._ch.insert(
            "event_dlq",
            [
                {
                    "dlq_id": dlq_id,
                    "tenant_id": tenant_id,
                    "device_id": device_id,
                    "subscription_id": subscription_id,
                    "event_id": event_id,
                    "target_type": target_type,
                    "raw_ref": raw_ref,
                    "reason": reason,
                    "detail": detail[:2000],
                    "retry_count": retry_count,
                    "max_retry": max_retry,
                    "status": status,
                    "replay_count": 0,
                    "replayed_at": None,
                    "ts": utcnow(),
                }
            ],
            dedup_token=str(dlq_id),
        )
        return dlq_id

    # --------------------------------------------------------------- dlq api
    async def list_dlq(
        self,
        tenant_id: UUID,
        *,
        status: str | None,
        reason: str | None,
        device_id: UUID | None,
        subscription_id: UUID | None,
        from_time: datetime | None,
        to_time: datetime | None,
        cursor: str | None,
        limit: int,
    ) -> tuple[list[dict[str, Any]], str | None]:
        clauses = [f"tenant_id = {_q(tenant_id)}"]
        if status:
            clauses.append(f"status = {_q(status)}")
        if reason:
            clauses.append(f"reason = {_q(reason)}")
        if device_id:
            clauses.append(f"device_id = {_q(device_id)}")
        if subscription_id:
            clauses.append(f"subscription_id = {_q(subscription_id)}")
        if from_time:
            clauses.append(f"ts >= {_q(_ch_dt(from_time))}")
        if to_time:
            clauses.append(f"ts <= {_q(_ch_dt(to_time))}")
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            cursor_ts = _ch_dt(parse_cursor_time(cursor_data.get("ts")))
            cursor_id = str(cursor_data.get("id") or "")
            clauses.append(
                f"(ts < {_q(cursor_ts)} OR "
                f"(ts = {_q(cursor_ts)} AND toString(dlq_id) < {_q(cursor_id)}))"
            )
        sql = (
            f"SELECT {_DLQ_COLUMNS} FROM event_dlq WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY ts DESC, dlq_id DESC LIMIT {int(limit) + 1}"
        )
        rows = await self._ch.query(sql)
        next_cursor: str | None = None
        if len(rows) > limit:
            rows = rows[:limit]
            last = rows[-1]
            next_cursor = encode_cursor(
                {"ts": iso(_parse_ch_dt(last["ts"])), "id": str(last["dlq_id"])}
            )
        return await self._decorate_dlq(tenant_id, rows), next_cursor

    async def get_dlq(self, tenant_id: UUID, dlq_id: UUID) -> dict[str, Any] | None:
        rows = await self._ch.query(
            f"SELECT {_DLQ_COLUMNS} FROM event_dlq WHERE tenant_id = {_q(tenant_id)} "
            f"AND dlq_id = {_q(dlq_id)} LIMIT 1"
        )
        if not rows:
            return None
        decorated = await self._decorate_dlq(tenant_id, rows)
        return decorated[0]

    async def replay_dlq(
        self, tenant_id: UUID, dlq_id: UUID, *, actor: str
    ) -> tuple[dict[str, Any], bool]:
        """按条重放；返回 (DLQ 行, 是否重复调用)。"""
        row = await self.get_dlq(tenant_id, dlq_id)
        if row is None:
            raise AppError(
                ErrorCode.DLQ_NOT_FOUND, "死信记录不存在", details={"dlqId": str(dlq_id)}
            )
        subscription_id = _as_uuid(row.get("subscription_id"))
        event_id = _as_uuid(row.get("event_id")) or _as_uuid(row.get("raw_ref"))
        if (
            row.get("reason") != DELIVERY_FAILURE_REASON
            or subscription_id is None
            or event_id is None
        ):
            raise AppError(
                ErrorCode.DLQ_NOT_REPLAYABLE,
                "该死信不是订阅投递失败或缺少重放所需引用",
                details={"dlqId": str(dlq_id), "reason": row.get("reason")},
            )
        if self._dlq_replays is None:
            raise AppError(
                ErrorCode.DLQ_NOT_REPLAYABLE,
                "重放台账未配置",
                details={"dlqId": str(dlq_id)},
            )

        ledger, claimed = await self._dlq_replays.claim(
            tenant_id, dlq_id, subscription_id=subscription_id, event_id=event_id
        )
        if not claimed:
            existing = await self._dlq_replays.get(tenant_id, dlq_id)
            if existing is None:
                raise AppError(
                    ErrorCode.DLQ_REPLAY_CONFLICT,
                    "死信重放状态不可用，请稍后重试",
                    details={"dlqId": str(dlq_id)},
                )
            if existing["status"] == "SUCCEEDED":
                row = await self.get_dlq(tenant_id, dlq_id) or row
                return row, True
            if existing["status"] != "FAILED":
                raise AppError(
                    ErrorCode.DLQ_REPLAY_CONFLICT,
                    "死信重放正在进行",
                    details={"dlqId": str(dlq_id)},
                )
            ledger = await self._dlq_replays.reclaim(tenant_id, dlq_id)
            if ledger is None:
                existing = await self._dlq_replays.get(tenant_id, dlq_id)
                if existing is not None and existing["status"] == "SUCCEEDED":
                    row = await self.get_dlq(tenant_id, dlq_id) or row
                    return row, True
                raise AppError(
                    ErrorCode.DLQ_REPLAY_CONFLICT,
                    "死信重放正在进行",
                    details={"dlqId": str(dlq_id)},
                )

        try:
            event = await self._load_event(tenant_id, event_id)
            subscription = await self._subs.get(tenant_id, subscription_id)
            if event is None or subscription is None:
                missing = "event" if event is None else "subscription"
                raise AppError(
                    ErrorCode.DLQ_NOT_REPLAYABLE,
                    f"重放所需的 {missing} 不存在",
                    details={
                        "dlqId": str(dlq_id),
                        "subscriptionId": str(subscription_id),
                        "eventId": str(event_id),
                    },
                )
            await self._deliver_with_retry(subscription, event)
        except AppError as exc:
            await self._dlq_replays.mark_failed(tenant_id, dlq_id, detail=exc.message)
            await self._set_dlq_status(tenant_id, dlq_id, "PENDING")
            raise
        except Exception as exc:  # noqa: BLE001 - 重放失败统一转为稳定错误码
            await self._dlq_replays.mark_failed(tenant_id, dlq_id, detail=str(exc))
            await self._set_dlq_status(tenant_id, dlq_id, "PENDING")
            raise AppError(
                ErrorCode.DLQ_REPLAY_FAILED,
                "死信重放投递失败",
                details={"dlqId": str(dlq_id), "error": str(exc)},
            ) from exc

        replayed_at = utcnow()
        await self._dlq_replays.mark_success(tenant_id, dlq_id, detail="replayed")
        await self._set_dlq_status(
            tenant_id, dlq_id, "REPLAYED", replayed_at=replayed_at, increment_replay=True
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="event_dlq.replay",
            target=f"event_dlq/{dlq_id}",
            result="SUCCESS",
            security_critical=False,
            after={
                "subscriptionId": str(subscription_id),
                "eventId": str(event_id),
                "targetType": row.get("target_type"),
            },
        )
        row = await self.get_dlq(tenant_id, dlq_id) or row
        row["status"] = "REPLAYED"
        row["replay_count"] = max(int(row.get("replay_count") or 0), 1)
        row["replayed_at"] = row.get("replayed_at") or replayed_at
        return row, False

    async def replay_dlq_batch(
        self, tenant_id: UUID, dlq_ids: list[UUID], *, actor: str
    ) -> dict[str, Any]:
        unique_ids = list(dict.fromkeys(dlq_ids))
        if len(unique_ids) > self._dlq_replay_batch_limit:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                f"单次批量重放不得超过 {self._dlq_replay_batch_limit} 条",
                details={"limit": self._dlq_replay_batch_limit, "requested": len(unique_ids)},
            )
        replayed = duplicates = failed = 0
        items: list[dict[str, Any]] = []
        for dlq_id in unique_ids:
            try:
                row, duplicate = await self.replay_dlq(tenant_id, dlq_id, actor=actor)
            except AppError as exc:
                failed += 1
                items.append(
                    {
                        "dlq_id": dlq_id,
                        "status": "FAILED",
                        "duplicate": False,
                        "error": {"code": exc.code, "message": exc.message},
                    }
                )
                continue
            if duplicate:
                duplicates += 1
            else:
                replayed += 1
            items.append(
                {
                    "dlq_id": dlq_id,
                    "status": row.get("status", "REPLAYED"),
                    "duplicate": duplicate,
                    "error": None,
                }
            )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="event_dlq.replay_batch",
            target="event_dlq",
            result="SUCCESS" if failed == 0 else "PARTIAL",
            security_critical=False,
            after={
                "requested": len(unique_ids),
                "replayed": replayed,
                "duplicates": duplicates,
                "failed": failed,
            },
        )
        return {
            "requested": len(unique_ids),
            "replayed": replayed,
            "duplicates": duplicates,
            "failed": failed,
            "items": items,
        }

    async def _load_event(self, tenant_id: UUID, event_id: UUID) -> dict[str, Any] | None:
        rows = await self._ch.query(
            f"SELECT * FROM event FINAL WHERE tenant_id = {_q(tenant_id)} "
            f"AND event_id = {_q(event_id)} LIMIT 1"
        )
        return _decode_event(rows[0]) if rows else None

    async def _set_dlq_status(
        self,
        tenant_id: UUID,
        dlq_id: UUID,
        status: str,
        *,
        replayed_at: datetime | None = None,
        increment_replay: bool = False,
    ) -> None:
        assignments = [f"status = {_q(status)}"]
        if increment_replay:
            assignments.append("replay_count = replay_count + 1")
        if replayed_at is not None:
            assignments.append(
                f"replayed_at = toDateTime64({_q(_ch_dt(replayed_at))}, 3, 'UTC')"
            )
        sql = (
            f"ALTER TABLE event_dlq UPDATE {', '.join(assignments)} "
            f"WHERE tenant_id = {_q(tenant_id)} AND dlq_id = {_q(dlq_id)} "
            "SETTINGS mutations_sync = 1"
        )
        try:
            await self._ch.command(sql)
        except Exception:  # noqa: BLE001 - 状态以 PG 台账为准，CH 仅用于展示
            logger.warning("更新 event_dlq 重放状态失败 dlq_id=%s", dlq_id, exc_info=True)

    async def _decorate_dlq(
        self, tenant_id: UUID, rows: list[dict[str, Any]]
    ) -> list[dict[str, Any]]:
        if not rows or self._dlq_replays is None:
            return rows
        ids = [UUID(str(row["dlq_id"])) for row in rows if row.get("dlq_id")]
        ledgers = await self._dlq_replays.get_many(tenant_id, ids)
        for row in rows:
            ledger = ledgers.get(str(row.get("dlq_id")))
            if ledger is None:
                row["status"] = row.get("status") or "PENDING"
                continue
            if ledger["status"] == "SUCCEEDED":
                row["status"] = "REPLAYED"
                row["replay_count"] = max(int(row.get("replay_count") or 0), 1)
                row["replayed_at"] = row.get("replayed_at") or ledger.get("updated_at")
            elif ledger["status"] == "REPLAYING":
                row["status"] = "REPLAYING"
            else:
                row["status"] = "PENDING"
        return rows

    # --------------------------------------------------------------- alarms
    async def _latest_alarm(
        self, tenant_id: UUID, device_id: UUID, dedupe_key: str
    ) -> dict[str, Any] | None:
        sql = (
            "SELECT * FROM alarm FINAL WHERE "
            f"tenant_id = {_q(tenant_id)} AND device_id = {_q(device_id)} "
            f"AND dedupe_key = {_q(dedupe_key)} ORDER BY last_seen DESC LIMIT 1"
        )
        rows = await self._ch.query(sql)
        return rows[0] if rows else None

    async def _insert_alarm(self, row: dict[str, Any]) -> None:
        await self._ch.insert("alarm", [row], dedup_token=str(row["alarm_id"]) + str(row["ingest_version"]))

    async def raise_alarm(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        code: str,
        level: str,
        dedupe_key: str,
        dedupe_window_sec: int,
        seen_at: datetime | None = None,
        suppressed_by: str | None = None,
        suppressed_until: datetime | None = None,
    ) -> dict[str, Any]:
        seen = seen_at or utcnow()
        existing = await self._latest_alarm(tenant_id, device_id, dedupe_key)
        if existing is not None and existing["state"] in ("ACTIVE", "ACKED", "SUPPRESSED"):
            last_seen = _parse_ch_dt(existing["last_seen"])
            if dedupe_window_sec <= 0 or (seen - last_seen).total_seconds() <= dedupe_window_sec:
                row = {
                    **existing,
                    "last_seen": seen,
                    "count": int(existing["count"]) + 1,
                    "level": level,
                    "suppressed_by": suppressed_by or existing["suppressed_by"],
                    "suppressed_until": suppressed_until or existing["suppressed_until"],
                    "ingest_version": int(existing["ingest_version"]) + 1,
                }
                await self._insert_alarm(row)
                return row
        row = {
            "alarm_id": uuid7(),
            "tenant_id": tenant_id,
            "device_id": device_id,
            "code": code,
            "level": level,
            "state": "SUPPRESSED" if suppressed_by else "ACTIVE",
            "first_seen": seen,
            "last_seen": seen,
            "count": 1,
            "cleared_at": None,
            "dedupe_key": dedupe_key,
            "suppressed_by": suppressed_by or "",
            "suppressed_until": suppressed_until,
            "ingest_version": 1,
        }
        await self._insert_alarm(row)
        if suppressed_by:
            await self._audit.append(
                tenant_id,
                actor="system",
                action="alarm.suppress",
                target=f"alarm/{row['alarm_id']}",
                result="SUCCESS",
                security_critical=False,
                after={"code": code, "until": iso(suppressed_until) if suppressed_until else None},
            )
        return row

    async def clear_alarm(
        self, tenant_id: UUID, device_id: UUID, *, code: str, cleared_at: datetime | None = None
    ) -> dict[str, Any] | None:
        existing = await self._latest_alarm(
            tenant_id, device_id, dedupe_key(tenant_id, device_id, code)
        )
        if existing is None:
            return None
        row = {
            **existing,
            "state": "CLEARED",
            "cleared_at": cleared_at or utcnow(),
            "last_seen": cleared_at or utcnow(),
            "ingest_version": int(existing["ingest_version"]) + 1,
        }
        await self._insert_alarm(row)
        return row

    async def get_alarm(self, tenant_id: UUID, alarm_id: UUID) -> dict[str, Any] | None:
        rows = await self._ch.query(
            f"SELECT * FROM alarm FINAL WHERE tenant_id = {_q(tenant_id)} "
            f"AND alarm_id = {_q(alarm_id)} LIMIT 1"
        )
        return rows[0] if rows else None

    async def patch_alarm(
        self,
        tenant_id: UUID,
        alarm_id: UUID,
        *,
        action: str,
        reason: str | None,
        until: datetime | None,
        actor: str,
    ) -> dict[str, Any]:
        existing = await self.get_alarm(tenant_id, alarm_id)
        if existing is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "告警不存在", details={"alarmId": str(alarm_id)})
        row = {
            **existing,
            "ingest_version": int(existing["ingest_version"]) + 1,
        }
        if action == "ack":
            row["state"] = "ACKED"
        elif action == "silence":
            row["state"] = "SUPPRESSED"
            row["suppressed_by"] = actor
            row["suppressed_until"] = until
        elif action == "clear":
            row["state"] = "CLEARED"
            row["cleared_at"] = utcnow()
        else:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "未知告警动作", details={"action": action})
        await self._insert_alarm(row)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action=f"alarm.{action}",
            target=f"alarm/{alarm_id}",
            result="SUCCESS",
            security_critical=False,
            before={"state": existing["state"]},
            after={"state": row["state"], "reason": reason},
        )
        return row

    async def list_alarms(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID | None,
        state: str | None,
        level: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        clauses = [f"tenant_id = {_q(tenant_id)}"]
        if device_id:
            clauses.append(f"device_id = {_q(device_id)}")
        if state:
            clauses.append(f"state = {_q(state)}")
        if level:
            clauses.append(f"level = {_q(level)}")
        sql = (
            "SELECT * FROM alarm FINAL WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY last_seen DESC LIMIT {int(limit)}"
        )
        return await self._ch.query(sql)

    # -------------------------------------------------------------- subscribe
    async def create_subscription(
        self, tenant_id: UUID, filter_: dict[str, Any], target: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        row = await self._subs.create(tenant_id, filter_, target)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="subscription.create",
            target=f"subscription/{row['subscription_id']}",
            result="SUCCESS",
            security_critical=False,
            after={"target": target.get("type")},
        )
        return row

    async def list_subscriptions(self, tenant_id: UUID) -> list[dict[str, Any]]:
        return await self._subs.list(tenant_id)

    async def delete_subscription(self, tenant_id: UUID, subscription_id: UUID, *, actor: str) -> None:
        await self._subs.delete(tenant_id, subscription_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="subscription.delete",
            target=f"subscription/{subscription_id}",
            result="SUCCESS",
            security_critical=False,
        )

    async def dispatch(self, envelope: dict[str, Any]) -> int:
        matches = await self._subs.matching(
            envelope["tenant_id"], str(envelope["event_type"]), str(envelope["level"])
        )
        scope: dict[str, Any] | None = None
        if any(_needs_device_scope(item.get("filter") or {}) for item in matches):
            scope = await self._device_scope(envelope)
        delivered = 0
        for subscription in matches:
            filter_ = subscription.get("filter") or {}
            if not _filter_matches(filter_, envelope, scope):
                continue
            target = subscription["target"]
            max_attempts = self._attempts_for(target)
            try:
                await self._deliver_with_retry(subscription, envelope)
                delivered += 1
                await self._subs.advance_cursor(
                    subscription["tenant_id"], subscription["subscription_id"], str(envelope["event_id"])
                )
            except Exception as exc:  # noqa: BLE001 - 单个订阅失败不阻塞其他订阅
                await self.record_dlq(
                    subscription["tenant_id"],
                    device_id=envelope.get("device_id"),
                    raw_ref=str(envelope.get("event_id")),
                    reason=DELIVERY_FAILURE_REASON,
                    detail=str(exc),
                    retry_count=max_attempts - 1,
                    max_retry=max_attempts - 1,
                    subscription_id=_as_uuid(subscription.get("subscription_id")),
                    event_id=_as_uuid(envelope.get("event_id")),
                    target_type=str(target.get("type") or ""),
                )
        return delivered

    def _attempts_for(self, target: dict[str, Any]) -> int:
        if target.get("type") == "mqtt":
            return self._mqtt_max_attempts
        return self._webhook_max_attempts

    def _backoff_for(self, target: dict[str, Any]) -> float:
        if target.get("type") == "mqtt":
            return self._mqtt_retry_backoff_s
        return self._webhook_retry_backoff_s

    async def _deliver_with_retry(
        self, subscription: dict[str, Any], envelope: dict[str, Any]
    ) -> int:
        """按目标类型执行指数退避重试；成功返回已消耗的重试次数。"""
        target = subscription["target"]
        max_attempts = self._attempts_for(target)
        backoff_s = self._backoff_for(target)
        for attempt in range(max_attempts):
            try:
                await self._deliver(subscription, envelope)
                return attempt
            except Exception:  # noqa: BLE001 - 统一由调用方写 DLQ
                if attempt + 1 >= max_attempts:
                    raise
                await asyncio.sleep(backoff_s * (2**attempt))
        return max_attempts - 1

    async def _device_scope(self, envelope: dict[str, Any]) -> dict[str, Any] | None:
        device = await self._registry.get_device(envelope["tenant_id"], envelope["device_id"])
        if device is None:
            return None
        model = await self._registry.get_device_model(envelope["tenant_id"], device["model_id"])
        return {
            "device_id": str(device["device_id"]),
            "site_id": str(device["site_id"]) if device.get("site_id") else None,
            "device_type": (model or {}).get("device_type"),
        }

    async def _deliver(self, subscription: dict[str, Any], envelope: dict[str, Any]) -> None:
        target = subscription["target"]
        payload = {
            "subscriptionId": str(subscription["subscription_id"]),
            "event": _jsonable(envelope),
        }
        if target.get("type") == "mqtt":
            await self._mqtt.publish(target, payload)
            return
        url = target.get("url")
        if not url or not _webhook_allowed(url):
            raise ValueError("webhook 目标不满足出网白名单")
        body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
        secret = (target.get("secret") or "").encode("utf-8")
        headers = {"Content-Type": "application/json"}
        if secret:
            headers["X-IOV-Signature"] = hmac.new(secret, body, hashlib.sha256).hexdigest()
        async with httpx.AsyncClient(timeout=self._webhook_timeout_s) as client:
            response = await client.post(url, content=body, headers=headers)
            response.raise_for_status()

    # ---------------------------------------------------------------- replay
    async def replay_events(
        self, tenant_id: UUID, event_ids: list[UUID], *, mapping_version: str | None = None
    ) -> int:
        if not event_ids:
            return 0
        ids = ", ".join(_q(item) for item in event_ids)
        rows = await self._ch.query(
            f"SELECT * FROM event FINAL WHERE tenant_id = {_q(tenant_id)} AND event_id IN ({ids})"
        )
        new_rows: list[dict[str, Any]] = []
        for row in rows:
            replay = {
                **row,
                "event_id": uuid7(),
                "replay_of": row["event_id"],
                "is_current": 1,
                "ingest_version": int(row.get("ingest_version") or 1) + 1,
                "mapping_version": mapping_version or row["mapping_version"],
            }
            new_rows.append(replay)
        if new_rows:
            await self._ch.insert("event", new_rows, dedup_token=str(uuid7()))
            await self._ch.command(
                f"ALTER TABLE event UPDATE is_current = 0 WHERE tenant_id = {_q(tenant_id)} "
                f"AND event_id IN ({ids})"
            )
        return len(new_rows)


def needs_device_scope(filter_: dict[str, Any]) -> bool:
    return bool(
        filter_.get("deviceTypes")
        or filter_.get("device_types")
        or filter_.get("siteIds")
        or filter_.get("site_ids")
    )


def filter_matches(
    filter_: dict[str, Any], envelope: dict[str, Any], scope: dict[str, Any] | None
) -> bool:
    """订阅过滤：空数组表示不按该维度过滤；各维度同时配置时取交集。

    与持久化订阅 ``SubscriptionRepository.matching`` 的 eventTypes/levels 语义保持
    一致，供 WebSocket/SSE/gRPC 实时通道复用。
    """
    device_ids = filter_.get("deviceIds") or filter_.get("device_ids") or []
    if device_ids and str(envelope["device_id"]) not in {str(item) for item in device_ids}:
        return False

    event_types = filter_.get("eventTypes") or filter_.get("event_types") or []
    if event_types and str(envelope.get("event_type") or "") not in {
        str(item) for item in event_types
    }:
        return False

    levels = filter_.get("levels") or []
    if levels and str(envelope.get("level") or "") not in {str(item) for item in levels}:
        return False

    site_ids = filter_.get("siteIds") or filter_.get("site_ids") or []
    device_types = filter_.get("deviceTypes") or filter_.get("device_types") or []
    if not site_ids and not device_types:
        return True
    if scope is None:
        return False
    if device_types and str(scope.get("device_type") or "") not in {str(item) for item in device_types}:
        return False
    if site_ids and str(scope.get("site_id") or "") not in {str(item) for item in site_ids}:
        return False
    return True


# 兼容旧内部调用
_needs_device_scope = needs_device_scope
_filter_matches = filter_matches


def _webhook_allowed(url: str) -> bool:
    parsed = urlparse(url)
    if parsed.scheme not in ("http", "https") or not parsed.hostname:
        return False
    try:
        address = ipaddress.ip_address(parsed.hostname)
    except ValueError:
        return True
    return not (address.is_private or address.is_loopback or address.is_link_local or address.is_reserved)


def _parse_ch_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    text = str(value).replace("T", " ")
    try:
        return datetime.fromisoformat(text).replace(tzinfo=UTC)
    except ValueError:
        return utcnow()


def _decode_event(row: dict[str, Any]) -> dict[str, Any]:
    payload = row.get("payload")
    if isinstance(payload, str):
        try:
            row["payload"] = json.loads(payload)
        except json.JSONDecodeError:
            row["payload"] = {"_raw": payload}
    return row


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_jsonable(v) for v in value]
    if isinstance(value, (datetime, UUID)):
        return iso(value) if isinstance(value, datetime) else str(value)
    return value


jsonable = _jsonable


def dedupe_key(tenant_id: UUID, device_id: UUID, code: str) -> str:
    return f"{tenant_id}:{device_id}:{code}"
