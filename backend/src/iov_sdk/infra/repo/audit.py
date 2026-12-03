"""审计仓储：按租户的追加式哈希链与查询校验。

安全关键审计同步落库（失败阻断或进本地持久队列），运营审计异步（《05》§1.18/§3.5）。
哈希链：``hash = HMAC-SHA256(key, prev_hash || canonical_payload)``，按租户串链。
"""

from __future__ import annotations

import hashlib
import hmac
import json
from datetime import datetime
from typing import Any
from uuid import UUID

from iov_sdk.infra.postgres import Postgres
from iov_sdk.kernel import iso, parse_cursor_time, utcnow, uuid7


def canonical_payload(
    *,
    audit_id: str,
    tenant_id: str,
    actor: str,
    action: str,
    target: str,
    before: dict[str, Any] | None,
    after: dict[str, Any] | None,
    ts: str,
    result: str,
    security_critical: bool,
) -> str:
    return json.dumps(
        {
            "auditId": audit_id,
            "tenantId": tenant_id,
            "actor": actor,
            "action": action,
            "target": target,
            "before": before,
            "after": after,
            "ts": ts,
            "result": result,
            "securityCritical": security_critical,
        },
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        default=str,
    )


class AuditRepository:
    def __init__(self, db: Postgres, hmac_key: str) -> None:
        self._db = db
        self._key = hmac_key.encode("utf-8")

    def _digest(self, prev_hash: str, payload: str) -> str:
        if self._key:
            return hmac.new(self._key, prev_hash.encode() + payload.encode(), hashlib.sha256).hexdigest()
        return hashlib.sha256(prev_hash.encode() + payload.encode()).hexdigest()

    async def append(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        action: str,
        target: str,
        result: str,
        security_critical: bool,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        audit_id = uuid7()
        ts = utcnow()
        payload = canonical_payload(
            audit_id=str(audit_id),
            tenant_id=str(tenant_id),
            actor=actor,
            action=action,
            target=target,
            before=before,
            after=after,
            ts=iso(ts),
            result=result,
            security_critical=security_critical,
        )
        async with self._db.transaction() as conn:
            # 首条记录不存在时 FOR UPDATE 无法加锁，使用租户级事务 advisory lock 串行化链。
            await conn.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", str(tenant_id)
            )
            head = await conn.fetchrow(
                "SELECT last_hash FROM audit_head WHERE tenant_id=$1 FOR UPDATE", tenant_id
            )
            prev_hash = head["last_hash"] if head else "0" * 64
            digest = self._digest(prev_hash, payload)
            row = await conn.fetchrow(
                """
                INSERT INTO audit_log
                    (audit_id, tenant_id, actor, action, target, before, after, ts, result,
                     security_critical, prev_hash, hash)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
                RETURNING *
                """,
                audit_id,
                tenant_id,
                actor,
                action,
                target,
                before,
                after,
                ts,
                result,
                security_critical,
                prev_hash,
                digest,
            )
            await conn.execute(
                """
                INSERT INTO audit_head (tenant_id, last_hash, last_audit_id, updated_at)
                VALUES ($1,$2,$3, now())
                ON CONFLICT (tenant_id) DO UPDATE
                  SET last_hash=EXCLUDED.last_hash, last_audit_id=EXCLUDED.last_audit_id,
                      updated_at=now()
                """,
                tenant_id,
                digest,
                audit_id,
            )
        assert row is not None
        return dict(row)

    async def query(
        self,
        tenant_id: UUID,
        *,
        from_time: datetime | None,
        to_time: datetime | None,
        cursor: str | None,
        limit: int,
    ) -> list[dict[str, Any]]:
        from iov_sdk.kernel import decode_cursor

        cursor_data = decode_cursor(cursor)
        clauses = ["tenant_id=$1"]
        args: list[Any] = [tenant_id]
        if from_time is not None:
            args.append(from_time)
            clauses.append(f"ts >= ${len(args)}")
        if to_time is not None:
            args.append(to_time)
            clauses.append(f"ts <= ${len(args)}")
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["ts"]), UUID(cursor_data["id"])])
            clauses.append(f"(ts, audit_id) < (${len(args) - 1}::timestamptz, ${len(args)}::uuid)")
        args.append(limit)
        sql = (
            "SELECT * FROM audit_log WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY ts DESC, audit_id DESC LIMIT ${len(args)}"
        )
        rows = await self._db.fetch(sql, *args)
        return [dict(row) for row in rows]

    async def verify(self, tenant_id: UUID) -> dict[str, Any]:
        """从链头回溯校验；返回是否完整及首个异常 auditId。"""
        rows = await self._db.fetch(
            "SELECT * FROM audit_log WHERE tenant_id=$1 ORDER BY ts, audit_id", tenant_id
        )
        prev_hash = "0" * 64
        for row in rows:
            payload = canonical_payload(
                audit_id=str(row["audit_id"]),
                tenant_id=str(row["tenant_id"]),
                actor=row["actor"],
                action=row["action"],
                target=row["target"],
                before=row["before"],
                after=row["after"],
                ts=iso(row["ts"]),
                result=row["result"],
                security_critical=row["security_critical"],
            )
            expected = self._digest(prev_hash, payload)
            if row["prev_hash"] != prev_hash or row["hash"] != expected:
                return {
                    "valid": False,
                    "brokenAt": str(row["audit_id"]),
                    "checked": len(rows),
                }
            prev_hash = row["hash"]
        return {"valid": True, "brokenAt": None, "checked": len(rows)}
