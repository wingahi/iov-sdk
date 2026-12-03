"""event-service：标准事件、告警、订阅与 DLQ（《05》§1.9）。

告警恢复必须落 CLEARED；抑制/去重结果写审计。订阅至少一次，订阅端幂等。
Webhook 出网做 SSRF 防护（拒绝私网/保留地址），失败重试并可选死信。
"""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse
from uuid import UUID

import httpx

from iov_sdk.infra.clickhouse import ClickHouseClient
from iov_sdk.infra.redpanda import RedpandaProducer
from iov_sdk.infra.repo import AuditRepository, SubscriptionRepository
from iov_sdk.kernel import iso, utcnow, uuid7

NORTHBOUND_TOPIC = "iov.northbound"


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


class EventService:
    def __init__(
        self,
        clickhouse: ClickHouseClient,
        subscriptions: SubscriptionRepository,
        audit: AuditRepository,
        producer: RedpandaProducer,
        *,
        webhook_timeout_s: float = 5.0,
    ) -> None:
        self._ch = clickhouse
        self._subs = subscriptions
        self._audit = audit
        self._producer = producer
        self._webhook_timeout_s = webhook_timeout_s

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
    ) -> None:
        await self._ch.insert(
            "event_dlq",
            [
                {
                    "dlq_id": uuid7(),
                    "tenant_id": tenant_id,
                    "device_id": device_id,
                    "raw_ref": raw_ref,
                    "reason": reason,
                    "detail": detail[:2000],
                    "retry_count": retry_count,
                    "ts": utcnow(),
                }
            ],
            dedup_token=str(uuid7()),
        )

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
        from iov_sdk.kernel.errors import AppError, ErrorCode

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
        delivered = 0
        for subscription in matches:
            filter_ = subscription.get("filter") or {}
            device_ids = filter_.get("deviceIds")
            if device_ids and str(envelope["device_id"]) not in {str(item) for item in device_ids}:
                continue
            try:
                await self._deliver(subscription, envelope)
                delivered += 1
                await self._subs.advance_cursor(
                    subscription["tenant_id"], subscription["subscription_id"], str(envelope["event_id"])
                )
            except Exception as exc:  # noqa: BLE001 - 单个订阅失败不阻塞其他订阅
                await self.record_dlq(
                    subscription["tenant_id"],
                    device_id=envelope.get("device_id"),
                    raw_ref=str(envelope.get("event_id")),
                    reason="subscription_delivery_failed",
                    detail=str(exc),
                )
        return delivered

    async def _deliver(self, subscription: dict[str, Any], envelope: dict[str, Any]) -> None:
        target = subscription["target"]
        payload = {
            "subscriptionId": str(subscription["subscription_id"]),
            "event": _jsonable(envelope),
        }
        if target.get("type") == "mqtt":
            await self._producer.publish(
                NORTHBOUND_TOPIC,
                payload,
                key=target.get("topic") or str(subscription["tenant_id"]),
            )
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


def dedupe_key(tenant_id: UUID, device_id: UUID, code: str) -> str:
    return f"{tenant_id}:{device_id}:{code}"
