"""异步任务仓储：导出 / 回放 / 导入状态查询。

对应《05》§1.10、§1.9：导出与回放为异步任务，限流且不阻塞实时链路。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.postgres import Postgres
from iov_sdk.kernel import (
    cursor_time,
    decode_cursor,
    encode_cursor,
    page_size,
    parse_cursor_time,
    uuid7,
)


class ExportTaskRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(
        self, tenant_id: UUID, data_type: str, format_: str, request: dict[str, Any]
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO export_task (task_id, tenant_id, data_type, format, request)
            VALUES ($1,$2,$3,$4,$5) RETURNING *
            """,
            uuid7(),
            tenant_id,
            data_type,
            format_,
            request,
        )
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, task_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM export_task WHERE tenant_id=$1 AND task_id=$2", tenant_id, task_id
        )
        return dict(row) if row else None

    async def list_for_tenant(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM export_task
                WHERE tenant_id=$1 AND (created_at, task_id) < ($2::timestamptz, $3::uuid)
                ORDER BY created_at DESC, task_id DESC LIMIT $4
                """,
                tenant_id,
                parse_cursor_time(cursor_data["createdAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM export_task WHERE tenant_id=$1
                ORDER BY created_at DESC, task_id DESC LIMIT $2
                """,
                tenant_id,
                size + 1,
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last["task_id"])})

    async def pending(self, limit: int) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            "SELECT * FROM export_task WHERE status='PENDING' ORDER BY created_at LIMIT $1", limit
        )
        return [dict(row) for row in rows]

    async def update(
        self,
        task_id: UUID,
        *,
        status: str,
        row_count: int = 0,
        object_key: str | None = None,
        download_url: str | None = None,
        error: dict[str, Any] | None = None,
    ) -> None:
        await self._db.execute(
            """
            UPDATE export_task SET
              status=$2, row_count=$3, object_key=$4, download_url=$5, error=$6, updated_at=now()
            WHERE task_id=$1
            """,
            task_id,
            status,
            row_count,
            object_key,
            download_url,
            error,
        )


class ReplayTaskRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(self, tenant_id: UUID, request: dict[str, Any]) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO replay_task (task_id, tenant_id, request)
            VALUES ($1,$2,$3) RETURNING *
            """,
            uuid7(),
            tenant_id,
            request,
        )
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, task_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM replay_task WHERE tenant_id=$1 AND task_id=$2", tenant_id, task_id
        )
        return dict(row) if row else None

    async def update(
        self,
        task_id: UUID,
        *,
        status: str,
        processed: int = 0,
        failed: int = 0,
        error: dict[str, Any] | None = None,
    ) -> None:
        await self._db.execute(
            """
            UPDATE replay_task SET
              status=$2, processed=$3, failed=$4, error=$5, updated_at=now()
            WHERE task_id=$1
            """,
            task_id,
            status,
            processed,
            failed,
            error,
        )
