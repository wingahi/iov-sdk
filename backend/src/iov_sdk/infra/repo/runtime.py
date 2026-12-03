"""运行时仓储：指令、指令尝试、事务性 Outbox。

指令先写本地 ``command`` + ``command_outbox`` 再发消息（《05》§1.7/§2.2）。
终态不可变；迟到回执只记录 ``late_reply`` 不改变终态。
"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

import asyncpg

from iov_sdk.infra.postgres import Postgres
from iov_sdk.kernel import (
    cursor_time,
    decode_cursor,
    encode_cursor,
    page_size,
    parse_cursor_time,
    uuid7,
)
from iov_sdk.kernel.errors import AppError, ErrorCode

TERMINAL_STATES = frozenset(
    {"SUCCEEDED", "REJECTED", "FAILED", "EXPIRED", "TIMEOUT", "CANCELED"}
)

# 乱序回执合并优先级：终态 > RUNNING > ACKED > SENT > QUEUED
_STATE_RANK = {
    "CREATED": 0,
    "QUEUED": 1,
    "SENT": 2,
    "ACKED": 3,
    "RUNNING": 4,
}


def _reuse_command(
    existing: Any, payload_hash: str, idempotency_key: str, cause: Exception | None
) -> tuple[dict[str, Any], bool]:
    if existing["payload_hash"] != payload_hash:
        raise AppError(
            ErrorCode.CMD_DUPLICATE,
            "幂等键已被不同参数占用",
            details={
                "commandId": str(existing["command_id"]),
                "idempotencyKey": idempotency_key,
            },
        ) from cause
    return dict(existing), False


class CommandRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID,
        service: str,
        params: dict[str, Any],
        timeout_ms: int,
        idempotency_key: str | None,
        payload_hash: str,
        expires_at: datetime,
        cell_id: str,
        epoch: int,
    ) -> tuple[dict[str, Any], bool]:
        """返回 (指令行, 是否新建)。幂等键命中且参数一致时返回原指令。"""
        command_id = uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO command
                    (command_id, tenant_id, device_id, service, params, state, attempt, timeout_ms,
                     idempotency_key, payload_hash, expires_at, cell_id, epoch)
                VALUES ($1,$2,$3,$4,$5,'CREATED',0,$6,$7,$8,$9,$10,$11)
                RETURNING *
                """,
                command_id,
                tenant_id,
                device_id,
                service,
                params,
                timeout_ms,
                idempotency_key,
                payload_hash,
                expires_at,
                cell_id,
                epoch,
            )
        except asyncpg.UniqueViolationError as exc:
            if not idempotency_key:
                raise
            existing = await self._db.fetchrow(
                "SELECT * FROM command WHERE tenant_id=$1 AND idempotency_key=$2",
                tenant_id,
                idempotency_key,
            )
            if existing is None:
                raise
            if existing["payload_hash"] != payload_hash:
                raise AppError(
                    ErrorCode.CMD_DUPLICATE,
                    "幂等键已被不同参数占用",
                    details={"commandId": str(existing["command_id"]), "idempotencyKey": idempotency_key},
                ) from exc
            return dict(existing), False
        assert row is not None
        return dict(row), True

    async def create_with_outbox(
        self,
        tenant_id: UUID,
        *,
        device_id: UUID,
        service: str,
        params: dict[str, Any],
        timeout_ms: int,
        idempotency_key: str | None,
        payload_hash: str,
        expires_at: datetime,
        cell_id: str,
        epoch: int,
        topic: str,
        envelope: dict[str, Any],
    ) -> tuple[dict[str, Any], bool]:
        """原子落库 command + command_outbox，再置 QUEUED（§1.7/§2.2）。

        幂等键先查后插；并发竞争触发唯一约束时事务回滚后在事务外重查，
        避免在已中止的事务中继续查询。
        """
        if idempotency_key:
            existing = await self._db.fetchrow(
                "SELECT * FROM command WHERE tenant_id=$1 AND idempotency_key=$2",
                tenant_id,
                idempotency_key,
            )
            if existing is not None:
                return _reuse_command(existing, payload_hash, idempotency_key, None)
        command_id = uuid7()
        try:
            async with self._db.pool.acquire() as conn:
                async with conn.transaction():
                    await conn.fetchrow(
                        """
                        INSERT INTO command
                            (command_id, tenant_id, device_id, service, params, state, attempt, timeout_ms,
                             idempotency_key, payload_hash, expires_at, cell_id, epoch)
                        VALUES ($1,$2,$3,$4,$5,'CREATED',0,$6,$7,$8,$9,$10,$11)
                        RETURNING *
                        """,
                        command_id,
                        tenant_id,
                        device_id,
                        service,
                        params,
                        timeout_ms,
                        idempotency_key,
                        payload_hash,
                        expires_at,
                        cell_id,
                        epoch,
                    )
                    await conn.execute(
                        """
                        INSERT INTO command_outbox (command_id, tenant_id, device_id, topic, payload)
                        VALUES ($1,$2,$3,$4,$5)
                        """,
                        command_id,
                        tenant_id,
                        device_id,
                        topic,
                        envelope,
                    )
                    await conn.execute(
                        "UPDATE command SET state='QUEUED', updated_at=now() WHERE command_id=$1",
                        command_id,
                    )
                    queued = await conn.fetchrow(
                        "SELECT * FROM command WHERE command_id=$1", command_id
                    )
        except asyncpg.UniqueViolationError as exc:
            if not idempotency_key:
                raise
            existing = await self._db.fetchrow(
                "SELECT * FROM command WHERE tenant_id=$1 AND idempotency_key=$2",
                tenant_id,
                idempotency_key,
            )
            if existing is None:
                raise
            return _reuse_command(existing, payload_hash, idempotency_key, exc)
        assert queued is not None
        return dict(queued), True

    async def get(self, tenant_id: UUID, command_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM command WHERE tenant_id=$1 AND command_id=$2", tenant_id, command_id
        )
        return dict(row) if row else None

    async def list_for_device(
        self, tenant_id: UUID, device_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM command
                WHERE tenant_id=$1 AND device_id=$2
                  AND (created_at, command_id) < ($3::timestamptz, $4::uuid)
                ORDER BY created_at DESC, command_id DESC LIMIT $5
                """,
                tenant_id,
                device_id,
                parse_cursor_time(cursor_data["createdAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM command WHERE tenant_id=$1 AND device_id=$2
                ORDER BY created_at DESC, command_id DESC LIMIT $3
                """,
                tenant_id,
                device_id,
                size + 1,
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last["command_id"])})

    async def enqueue_outbox(
        self,
        command_id: UUID,
        tenant_id: UUID,
        device_id: UUID,
        topic: str,
        payload: dict[str, Any],
    ) -> None:
        await self._db.execute(
            """
            INSERT INTO command_outbox (command_id, tenant_id, device_id, topic, payload)
            VALUES ($1,$2,$3,$4,$5)
            ON CONFLICT (command_id) DO NOTHING
            """,
            command_id,
            tenant_id,
            device_id,
            topic,
            payload,
        )

    async def due_outbox(self, limit: int) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM command_outbox
            WHERE status IN ('PENDING','FAILED') AND next_retry_at <= now()
            ORDER BY created_at LIMIT $1
            """,
            limit,
        )
        return [dict(row) for row in rows]

    async def mark_outbox(
        self, command_id: UUID, *, status: str, error: dict[str, Any] | None, retry_delay_s: int
    ) -> None:
        await self._db.execute(
            """
            UPDATE command_outbox SET
              status=$2,
              retry_count = retry_count + CASE WHEN $2 = 'FAILED' THEN 1 ELSE 0 END,
              next_retry_at = now() + make_interval(secs => $3),
              updated_at = now()
            WHERE command_id=$1
            """,
            command_id,
            status,
            retry_delay_s,
        )

    async def add_attempt(
        self,
        command_id: UUID,
        attempt: int,
        *,
        error: dict[str, Any] | None = None,
        reply_state: str | None = None,
    ) -> None:
        await self._db.execute(
            """
            INSERT INTO command_attempt (command_id, attempt, error, reply_state)
            VALUES ($1,$2,$3,$4)
            ON CONFLICT (command_id, attempt) DO UPDATE
              SET error=COALESCE(EXCLUDED.error, command_attempt.error),
                  reply_state=COALESCE(EXCLUDED.reply_state, command_attempt.reply_state)
            """,
            command_id,
            attempt,
            error,
            reply_state,
        )

    async def list_attempts(self, command_id: UUID) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            "SELECT * FROM command_attempt WHERE command_id=$1 ORDER BY attempt", command_id
        )
        return [dict(row) for row in rows]

    async def transition(
        self,
        tenant_id: UUID,
        command_id: UUID,
        target: str,
        *,
        allowed_from: set[str] | frozenset[str],
        error: dict[str, Any] | None = None,
        increment_attempt: bool = False,
    ) -> dict[str, Any] | None:
        args: list[Any] = [tenant_id, command_id, target, error, list(allowed_from)]
        sql = """
            UPDATE command SET
              state=$3,
              error=COALESCE($4, error),
              attempt = attempt + CASE WHEN $6 THEN 1 ELSE 0 END,
              terminal_at = CASE WHEN $3 = ANY($7::text[]) THEN now() ELSE terminal_at END,
              updated_at = now()
            WHERE tenant_id=$1 AND command_id=$2 AND state = ANY($5::text[])
            RETURNING *
        """
        args.extend([increment_attempt, list(TERMINAL_STATES)])
        row = await self._db.fetchrow(sql, *args)
        return dict(row) if row else None

    async def reply(
        self,
        tenant_id: UUID,
        command_id: UUID,
        target: str,
        *,
        incoming_rank: int,
        error: dict[str, Any] | None,
    ) -> tuple[dict[str, Any] | None, bool]:
        """合并回执；返回 (指令行, 是否为迟到回执)。"""
        async with self._db.transaction() as conn:
            row = await conn.fetchrow(
                "SELECT * FROM command WHERE tenant_id=$1 AND command_id=$2 FOR UPDATE",
                tenant_id,
                command_id,
            )
            if row is None:
                return None, False
            current = row["state"]
            if current in TERMINAL_STATES:
                await conn.execute(
                    """
                    UPDATE command SET late_reply=TRUE, updated_at=now() WHERE command_id=$1
                    """,
                    command_id,
                )
                return dict(row), True
            is_terminal = target in TERMINAL_STATES
            advance = is_terminal or incoming_rank >= _STATE_RANK.get(current, 0)
            if advance:
                updated = await conn.fetchrow(
                    """
                    UPDATE command SET
                      state=$3,
                      error=COALESCE($4, error),
                      terminal_at = CASE WHEN $3 = ANY($5::text[]) THEN now() ELSE terminal_at END,
                      updated_at = now()
                    WHERE command_id=$1 AND tenant_id=$2
                    RETURNING *
                    """,
                    command_id,
                    tenant_id,
                    target,
                    error,
                    list(TERMINAL_STATES),
                )
                return (dict(updated) if updated else dict(row)), False
            return dict(row), False

    async def cancel(self, tenant_id: UUID, command_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE command SET state='CANCELED', terminal_at=now(), updated_at=now()
            WHERE tenant_id=$1 AND command_id=$2
              AND state IN ('CREATED','QUEUED','SENT','ACKED','RUNNING')
            RETURNING *
            """,
            tenant_id,
            command_id,
        )
        return dict(row) if row else None

    async def due_timeouts(self, limit: int) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM command
            WHERE state IN ('CREATED','QUEUED','SENT','ACKED','RUNNING')
              AND expires_at <= now()
            ORDER BY expires_at LIMIT $1
            """,
            limit,
        )
        return [dict(row) for row in rows]

    async def mark_expired_or_timeout(self, tenant_id: UUID, command_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE command SET
              state = CASE WHEN state IN ('CREATED','QUEUED') THEN 'EXPIRED' ELSE 'TIMEOUT' END,
              terminal_at = now(),
              updated_at = now()
            WHERE tenant_id=$1 AND command_id=$2
              AND state IN ('CREATED','QUEUED','SENT','ACKED','RUNNING')
            RETURNING *
            """,
            tenant_id,
            command_id,
        )
        return dict(row) if row else None
