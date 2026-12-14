"""协议网关仓储：实例、连接会话与点位映射。

对应《05-详细设计》§1.2 网关汇聚与 §4.4 Topic 约定；所有查询强制租户谓词。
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


def _row(record: asyncpg.Record | None) -> dict[str, Any] | None:
    if record is None:
        return None
    data = dict(record)
    for key in ("config", "credentials", "metrics", "enum_map", "metadata"):
        if key in data and data[key] is None:
            data[key] = {}
    for key in ("scale", "offset"):
        if key in data and data[key] is not None:
            data[key] = float(data[key])
    return data


class GatewayRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    # ---------------------------------------------------------------- instance
    async def create_instance(self, tenant_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
        gateway_id = uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO gateway_instance
                    (gateway_id, tenant_id, name, protocol, config, description, status)
                VALUES ($1,$2,$3,$4,$5,$6,'STOPPED')
                RETURNING *
                """,
                gateway_id,
                tenant_id,
                payload["name"],
                payload["protocol"],
                payload.get("config") or {},
                payload.get("description") or "",
            )
        except (asyncpg.UniqueViolationError, DependencyUnavailable) as exc:
            if not _unique_violation(exc):
                raise
            raise AppError(
                ErrorCode.GW_DUPLICATE,
                "网关名称已存在",
                details={"name": payload.get("name")},
            ) from exc
        assert row is not None
        return _row(row) or {}

    async def get_instance(self, tenant_id: UUID, gateway_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM gateway_instance WHERE tenant_id=$1 AND gateway_id=$2",
            tenant_id,
            gateway_id,
        )
        return _row(row)

    async def list_instances(
        self,
        tenant_id: UUID,
        cursor: str | None,
        limit: int | None,
        *,
        protocol: str | None = None,
        status: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        filters = ["tenant_id=$1"]
        args: list[Any] = [tenant_id]
        if protocol:
            args.append(protocol)
            filters.append(f"protocol=${len(args)}")
        if status:
            args.append(status)
            filters.append(f"status=${len(args)}")
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["createdAt"]), UUID(cursor_data["id"])])
            filters.append(f"(created_at, gateway_id) < (${len(args) - 1}::timestamptz, ${len(args)}::uuid)")
        args.append(size + 1)
        sql = (
            "SELECT * FROM gateway_instance WHERE "
            + " AND ".join(filters)
            + f" ORDER BY created_at DESC, gateway_id DESC LIMIT ${len(args)}"
        )
        rows = await self._db.fetch(sql, *args)
        items = [_row(row) or {} for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor(
            {"createdAt": cursor_time(last["created_at"]), "id": str(last["gateway_id"])}
        )

    async def list_running_instances(self) -> list[dict[str, Any]]:
        """跨租户读取运行中实例，仅用于进程启动恢复。"""
        rows = await self._db.fetch(
            "SELECT * FROM gateway_instance WHERE status IN ('RUNNING','STARTING') ORDER BY created_at"
        )
        return [_row(row) or {} for row in rows]

    async def update_instance(
        self, tenant_id: UUID, gateway_id: UUID, fields: dict[str, Any]
    ) -> dict[str, Any] | None:
        allowed = {"name", "config", "description"}
        updates = {key: value for key, value in fields.items() if key in allowed and value is not None}
        if not updates:
            return await self.get_instance(tenant_id, gateway_id)
        assignments = []
        args: list[Any] = [tenant_id, gateway_id]
        for key, value in updates.items():
            args.append(value)
            assignments.append(f'"{key}"=${len(args)}')
        try:
            row = await self._db.fetchrow(
                f"""
                UPDATE gateway_instance SET {", ".join(assignments)}, updated_at=now()
                WHERE tenant_id=$1 AND gateway_id=$2
                RETURNING *
                """,
                *args,
            )
        except (asyncpg.UniqueViolationError, DependencyUnavailable) as exc:
            if not _unique_violation(exc):
                raise
            raise AppError(
                ErrorCode.GW_DUPLICATE,
                "网关名称已存在",
                details={"name": fields.get("name")},
            ) from exc
        return _row(row)

    async def set_status(
        self,
        tenant_id: UUID,
        gateway_id: UUID,
        status: str,
        *,
        last_error: str | None = None,
        started: bool = False,
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE gateway_instance SET
              status=$3,
              last_error=$4,
              last_started_at = CASE WHEN $5 THEN now() ELSE last_started_at END,
              updated_at=now()
            WHERE tenant_id=$1 AND gateway_id=$2
            RETURNING *
            """,
            tenant_id,
            gateway_id,
            status,
            last_error,
            started,
        )
        return _row(row)

    async def delete_instance(self, tenant_id: UUID, gateway_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM gateway_instance WHERE tenant_id=$1 AND gateway_id=$2",
            tenant_id,
            gateway_id,
        )
        return result.endswith("1")

    # -------------------------------------------------------------- connection
    async def upsert_connection(
        self,
        tenant_id: UUID,
        gateway_id: UUID,
        *,
        device_key: str,
        device_id: UUID | None = None,
        state: str = "CONNECTED",
        remote_addr: str = "",
        session_id: str = "",
        metrics: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO gateway_connection
                (connection_id, tenant_id, gateway_id, device_id, device_key, state,
                 remote_addr, session_id, connected_at, last_seen_at, metrics)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,now(),now(),$9)
            ON CONFLICT (gateway_id, device_key) DO UPDATE SET
              device_id=COALESCE(EXCLUDED.device_id, gateway_connection.device_id),
              state=EXCLUDED.state,
              remote_addr=EXCLUDED.remote_addr,
              session_id=EXCLUDED.session_id,
              last_seen_at=now(),
              metrics=EXCLUDED.metrics,
              updated_at=now()
            RETURNING *
            """,
            uuid7(),
            tenant_id,
            gateway_id,
            device_id,
            device_key,
            state,
            remote_addr,
            session_id,
            metrics or {},
        )
        return _row(row) or {}

    async def list_connections(
        self, tenant_id: UUID, gateway_id: UUID, limit: int | None = None
    ) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM gateway_connection
            WHERE tenant_id=$1 AND gateway_id=$2
            ORDER BY last_seen_at DESC LIMIT $3
            """,
            tenant_id,
            gateway_id,
            page_size(limit, default=200),
        )
        return [_row(row) or {} for row in rows]

    async def mark_connection(
        self, tenant_id: UUID, gateway_id: UUID, device_key: str, state: str
    ) -> None:
        await self._db.execute(
            """
            UPDATE gateway_connection SET state=$4, updated_at=now(), last_seen_at=now()
            WHERE tenant_id=$1 AND gateway_id=$2 AND device_key=$3
            """,
            tenant_id,
            gateway_id,
            device_key,
            state,
        )

    # ------------------------------------------------------------- point mapping
    async def create_point(
        self, tenant_id: UUID, gateway_id: UUID, payload: dict[str, Any]
    ) -> dict[str, Any]:
        point_id = uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO gateway_point_mapping
                    (point_id, tenant_id, gateway_id, device_id, device_key, protocol,
                     source, target, data_type, scale, "offset", unit, enum_map, writable, metadata)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
                RETURNING *
                """,
                point_id,
                tenant_id,
                gateway_id,
                payload.get("device_id"),
                payload.get("device_key") or "",
                payload["protocol"],
                payload["source"],
                payload["target"],
                payload["data_type"],
                payload.get("scale", 1.0),
                payload.get("offset", 0.0),
                payload.get("unit"),
                payload.get("enum_map") or {},
                bool(payload.get("writable", False)),
                payload.get("metadata") or {},
            )
        except (asyncpg.UniqueViolationError, DependencyUnavailable) as exc:
            if not _unique_violation(exc):
                raise
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位映射重复",
                details={"source": payload.get("source"), "target": payload.get("target")},
            ) from exc
        assert row is not None
        return _row(row) or {}

    async def list_points(
        self,
        tenant_id: UUID,
        gateway_id: UUID,
        *,
        device_key: str | None = None,
    ) -> list[dict[str, Any]]:
        if device_key:
            rows = await self._db.fetch(
                """
                SELECT * FROM gateway_point_mapping
                WHERE tenant_id=$1 AND gateway_id=$2 AND (device_key=$3 OR device_key='')
                ORDER BY created_at
                """,
                tenant_id,
                gateway_id,
                device_key,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM gateway_point_mapping
                WHERE tenant_id=$1 AND gateway_id=$2
                ORDER BY created_at
                """,
                tenant_id,
                gateway_id,
            )
        return [_row(row) or {} for row in rows]

    async def get_point(
        self, tenant_id: UUID, gateway_id: UUID, point_id: UUID
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM gateway_point_mapping
            WHERE tenant_id=$1 AND gateway_id=$2 AND point_id=$3
            """,
            tenant_id,
            gateway_id,
            point_id,
        )
        return _row(row)

    async def update_point(
        self, tenant_id: UUID, gateway_id: UUID, point_id: UUID, payload: dict[str, Any]
    ) -> dict[str, Any] | None:
        allowed = {
            "device_id",
            "device_key",
            "source",
            "target",
            "data_type",
            "scale",
            "offset",
            "unit",
            "enum_map",
            "writable",
            "metadata",
        }
        updates = {key: value for key, value in payload.items() if key in allowed}
        if not updates:
            return await self.get_point(tenant_id, gateway_id, point_id)
        assignments = []
        args: list[Any] = [tenant_id, gateway_id, point_id]
        for key, value in updates.items():
            args.append(value)
            assignments.append(f'"{key}"=${len(args)}')
        try:
            row = await self._db.fetchrow(
                f"""
                UPDATE gateway_point_mapping SET {", ".join(assignments)}, updated_at=now()
                WHERE tenant_id=$1 AND gateway_id=$2 AND point_id=$3
                RETURNING *
                """,
                *args,
            )
        except asyncpg.UniqueViolationError as exc:
            raise AppError(ErrorCode.GW_POINT_INVALID, "点位映射重复") from exc
        return _row(row)

    async def delete_point(self, tenant_id: UUID, gateway_id: UUID, point_id: UUID) -> bool:
        result = await self._db.execute(
            """
            DELETE FROM gateway_point_mapping
            WHERE tenant_id=$1 AND gateway_id=$2 AND point_id=$3
            """,
            tenant_id,
            gateway_id,
            point_id,
        )
        return result.endswith("1")
