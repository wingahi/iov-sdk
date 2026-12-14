"""边缘代理仓储：注册信息、本地阈值规则与最近交互时间。"""

from __future__ import annotations

from decimal import Decimal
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
)


def _row(row: asyncpg.Record | None) -> dict[str, Any] | None:
    if row is None:
        return None
    data = dict(row)
    ratio = data.get("spool_max_disk_ratio")
    if isinstance(ratio, Decimal):
        data["spool_max_disk_ratio"] = float(ratio)
    data["threshold_rules"] = data.get("threshold_rules") or []
    return data


class EdgeAgentRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def upsert(
        self,
        tenant_id: UUID,
        edge_id: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO edge_agent (
              tenant_id, edge_id, name, cell_id, site_id, status, threshold_rules,
              spool_max_days, spool_max_disk_ratio
            )
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            ON CONFLICT (tenant_id, edge_id) DO UPDATE SET
              name = EXCLUDED.name,
              cell_id = EXCLUDED.cell_id,
              site_id = EXCLUDED.site_id,
              status = EXCLUDED.status,
              threshold_rules = EXCLUDED.threshold_rules,
              spool_max_days = EXCLUDED.spool_max_days,
              spool_max_disk_ratio = EXCLUDED.spool_max_disk_ratio,
              updated_at = now()
            RETURNING *
            """,
            tenant_id,
            edge_id,
            payload.get("name"),
            payload.get("cell_id"),
            payload.get("site_id"),
            payload.get("status", "ACTIVE"),
            payload.get("threshold_rules", []),
            int(payload.get("spool_max_days", 7)),
            float(payload.get("spool_max_disk_ratio", 0.2)),
        )
        assert row is not None
        return _row(row) or {}

    async def get(self, tenant_id: UUID, edge_id: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM edge_agent WHERE tenant_id=$1 AND edge_id=$2",
            tenant_id,
            edge_id,
        )
        return _row(row)

    async def list(
        self,
        tenant_id: UUID,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            created_at = parse_cursor_time(cursor_data.get("createdAt"))
            rows = await self._db.fetch(
                """
                SELECT * FROM edge_agent
                WHERE tenant_id=$1 AND (created_at, edge_id) < ($2::timestamptz, $3)
                ORDER BY created_at DESC, edge_id DESC LIMIT $4
                """,
                tenant_id,
                created_at,
                cursor_data.get("edgeId"),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM edge_agent WHERE tenant_id=$1
                ORDER BY created_at DESC, edge_id DESC LIMIT $2
                """,
                tenant_id,
                size + 1,
            )
        items = [_row(row) or {} for row in rows[:size]]
        next_cursor = None
        if len(rows) > size and items:
            last = items[-1]
            next_cursor = encode_cursor(
                {"createdAt": cursor_time(last["created_at"]), "edgeId": last["edge_id"]}
            )
        return items, next_cursor

    async def delete(self, tenant_id: UUID, edge_id: str) -> bool:
        result = await self._db.execute(
            "DELETE FROM edge_agent WHERE tenant_id=$1 AND edge_id=$2",
            tenant_id,
            edge_id,
        )
        return result.endswith("1")

    async def touch(
        self,
        tenant_id: UUID,
        edge_id: str,
        *,
        seen: bool = False,
        ingest: bool = False,
        flush: bool = False,
    ) -> None:
        await self._db.execute(
            """
            UPDATE edge_agent SET
              last_seen_at = CASE WHEN $3 THEN now() ELSE last_seen_at END,
              last_ingest_at = CASE WHEN $4 THEN now() ELSE last_ingest_at END,
              last_flush_at = CASE WHEN $5 THEN now() ELSE last_flush_at END,
              updated_at = now()
            WHERE tenant_id=$1 AND edge_id=$2
            """,
            tenant_id,
            edge_id,
            seen,
            ingest,
            flush,
        )
