"""北向入站 Webhook 仓储：回调配置与投递结果。

对应《05-详细设计》§1.11：业务系统注册回调配置，平台按签名校验后受理；
``(tenant_id, webhook_id, idempotency_key)`` 唯一约束提供持久化幂等。
"""

from __future__ import annotations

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
from iov_sdk.kernel.errors import AppError, DependencyUnavailable, ErrorCode


def _unique_violation(exc: BaseException) -> bool:
    """Postgres.acquire 会把 PostgresError 包装为 DependencyUnavailable，需沿 cause 识别唯一键冲突。"""
    return isinstance(exc, asyncpg.UniqueViolationError) or isinstance(
        exc.__cause__, asyncpg.UniqueViolationError
    )


class InboundWebhookRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    # ------------------------------------------------------------- configs
    async def create(
        self,
        tenant_id: UUID,
        *,
        name: str,
        description: str,
        secret_cipher: str,
        clock_skew_s: int,
    ) -> dict[str, Any]:
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO inbound_webhook
                    (webhook_id, tenant_id, name, description, secret_cipher, clock_skew_s)
                VALUES ($1,$2,$3,$4,$5,$6)
                RETURNING *
                """,
                uuid7(),
                tenant_id,
                name,
                description,
                secret_cipher,
                clock_skew_s,
            )
        except (asyncpg.UniqueViolationError, DependencyUnavailable) as exc:
            if not _unique_violation(exc):
                raise
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_NAME_CONFLICT,
                "回调配置名称已存在",
                details={"name": name},
            ) from exc
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, webhook_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM inbound_webhook WHERE tenant_id=$1 AND webhook_id=$2",
            tenant_id,
            webhook_id,
        )
        return dict(row) if row else None

    async def get_by_id(self, webhook_id: UUID) -> dict[str, Any] | None:
        """入站请求没有租户上下文，只能按 webhookId 定位配置。"""
        row = await self._db.fetchrow(
            "SELECT * FROM inbound_webhook WHERE webhook_id=$1", webhook_id
        )
        return dict(row) if row else None

    async def list_for_tenant(self, tenant_id: UUID) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            "SELECT * FROM inbound_webhook WHERE tenant_id=$1 ORDER BY created_at DESC",
            tenant_id,
        )
        return [dict(row) for row in rows]

    async def set_status(
        self, tenant_id: UUID, webhook_id: UUID, status: str
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE inbound_webhook SET status=$3, updated_at=now()
            WHERE tenant_id=$1 AND webhook_id=$2 RETURNING *
            """,
            tenant_id,
            webhook_id,
            status,
        )
        return dict(row) if row else None

    async def delete(self, tenant_id: UUID, webhook_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM inbound_webhook WHERE tenant_id=$1 AND webhook_id=$2",
            tenant_id,
            webhook_id,
        )
        return result.endswith("1")

    async def touch_received(self, webhook_id: UUID) -> None:
        await self._db.execute(
            "UPDATE inbound_webhook SET last_received_at=now() WHERE webhook_id=$1",
            webhook_id,
        )

    # ----------------------------------------------------------- deliveries
    async def find_delivery(
        self, tenant_id: UUID, webhook_id: UUID, idempotency_key: str
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM inbound_webhook_delivery
            WHERE tenant_id=$1 AND webhook_id=$2 AND idempotency_key=$3
            """,
            tenant_id,
            webhook_id,
            idempotency_key,
        )
        return dict(row) if row else None

    async def create_delivery(
        self,
        tenant_id: UUID,
        *,
        webhook_id: UUID,
        idempotency_key: str,
        request_digest: str,
        event_type: str,
        payload: dict[str, Any],
        result: dict[str, Any],
        nonce: str,
        source_ip: str,
    ) -> tuple[dict[str, Any], bool]:
        """返回 (投递结果, 是否首次入库)；并发重复投递由唯一约束兜底。"""
        delivery_id = uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO inbound_webhook_delivery
                    (delivery_id, tenant_id, webhook_id, idempotency_key,
                     request_digest, event_type, payload, result, nonce,
                     source_ip, processed_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10, now())
                ON CONFLICT (tenant_id, webhook_id, idempotency_key) DO NOTHING
                RETURNING *
                """,
                delivery_id,
                tenant_id,
                webhook_id,
                idempotency_key,
                request_digest,
                event_type,
                payload,
                result,
                nonce,
                source_ip,
            )
        except (asyncpg.UniqueViolationError, DependencyUnavailable) as exc:
            if not _unique_violation(exc):
                raise
            row = None
        if row is not None:
            return dict(row), True
        existing = await self.find_delivery(tenant_id, webhook_id, idempotency_key)
        if existing is None:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "投递结果写入后读取失败",
                details={"webhookId": str(webhook_id)},
            )
        return existing, False

    async def get_delivery(
        self, tenant_id: UUID, webhook_id: UUID, delivery_id: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM inbound_webhook_delivery
            WHERE tenant_id=$1 AND webhook_id=$2 AND delivery_id=$3
            """,
            tenant_id,
            webhook_id,
            delivery_id,
        )
        return dict(row) if row else None

    async def list_deliveries(
        self,
        tenant_id: UUID,
        webhook_id: UUID,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM inbound_webhook_delivery
                WHERE tenant_id=$1 AND webhook_id=$2
                  AND (received_at, delivery_id) < ($3::timestamptz, $4::uuid)
                ORDER BY received_at DESC, delivery_id DESC LIMIT $5
                """,
                tenant_id,
                webhook_id,
                parse_cursor_time(cursor_data["receivedAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM inbound_webhook_delivery
                WHERE tenant_id=$1 AND webhook_id=$2
                ORDER BY received_at DESC, delivery_id DESC LIMIT $3
                """,
                tenant_id,
                webhook_id,
                size + 1,
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor(
            {"receivedAt": cursor_time(last["received_at"]), "id": str(last["delivery_id"])}
        )
