"""设备直连接入仓储：按 device_key/device_id 解析身份、凭据与设备类型。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.postgres import Postgres

_SELECT = """
    SELECT d.tenant_id, d.device_id, d.device_key, d.status, d.labels, d.cell_id,
           d.heartbeat_interval_s,
           i.auth_type, i.secret_hash, i.cert_fingerprint, i.revoked_at,
           COALESCE(m.device_type, '') AS device_type
    FROM device d
    LEFT JOIN device_identity i
        ON i.tenant_id = d.tenant_id AND i.device_id = d.device_id
    LEFT JOIN device_model m
        ON m.tenant_id = d.tenant_id AND m.model_id = d.model_id
"""


def _row(row: Any) -> dict[str, Any]:
    data = dict(row)
    data["labels"] = data.get("labels") or {}
    return data


class DeviceIngestRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def resolve_by_key(
        self, device_key: str, tenant_id: UUID | None = None, limit: int = 10
    ) -> list[dict[str, Any]]:
        """按设备键解析身份；未指定租户时可能返回多条，由调用方判定歧义。"""
        if tenant_id is None:
            rows = await self._db.fetch(
                _SELECT + " WHERE d.device_key=$1 AND d.deleted_at IS NULL LIMIT $2",
                device_key,
                limit,
            )
        else:
            rows = await self._db.fetch(
                _SELECT
                + " WHERE d.device_key=$1 AND d.tenant_id=$2 AND d.deleted_at IS NULL LIMIT $3",
                device_key,
                tenant_id,
                limit,
            )
        return [_row(row) for row in rows]

    async def get_device(
        self, tenant_id: UUID, device_id: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            _SELECT + " WHERE d.tenant_id=$1 AND d.device_id=$2 AND d.deleted_at IS NULL",
            tenant_id,
            device_id,
        )
        return _row(row) if row else None

    async def touch_heartbeat(self, tenant_id: UUID, device_id: UUID) -> None:
        """直连接入按周期刷新心跳；仅更新非终态设备。"""
        await self._db.execute(
            "UPDATE device SET last_heartbeat_at=now() "
            "WHERE tenant_id=$1 AND device_id=$2 "
            "AND status IN ('REGISTERED','ACTIVE','DEGRADED','OFFLINE')",
            tenant_id,
            device_id,
        )
