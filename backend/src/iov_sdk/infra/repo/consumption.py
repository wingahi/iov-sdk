"""原始报文消费策略仓储（《05》§1.8/§1.10）。

租户级策略落 PostgreSQL，normalizer 通过进程内缓存读取，避免每条报文查库；
管理接口写入后立即更新本地缓存。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.postgres import Postgres


class TenantConsumptionPolicyRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def get(self, tenant_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM tenant_consumption_policy WHERE tenant_id=$1", tenant_id
        )
        return dict(row) if row else None

    async def upsert(
        self, tenant_id: UUID, *, mode: str, actor: str
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO tenant_consumption_policy (tenant_id, mode, updated_by, updated_at)
            VALUES ($1, $2, $3, now())
            ON CONFLICT (tenant_id) DO UPDATE
              SET mode = EXCLUDED.mode,
                  updated_by = EXCLUDED.updated_by,
                  updated_at = now()
            RETURNING *
            """,
            tenant_id,
            mode,
            actor,
        )
        assert row is not None
        return dict(row)

    async def delete(self, tenant_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM tenant_consumption_policy WHERE tenant_id=$1", tenant_id
        )
        return result.endswith("1")
