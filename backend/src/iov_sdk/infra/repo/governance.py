"""治理域仓储：物模型 / 映射 / 字典 / 驱动 / 配置 / 订阅 / 脱敏 / 待治理 / Cell / 租户 / 凭证。

对应《05-详细设计》§1.4、§1.5、§1.2、§1.13、§1.9、§1.10、§1.17、§1.18。
所有版本对象（模型/映射/驱动/配置）均不可变，更新以新增版本表达。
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
from iov_sdk.kernel.errors import AppError, ErrorCode

# 租户级查询统一使用的租户谓词列（PG RLS 之外的显式强制层）。
TENANT_PREDICATE = "tenant_id = $1"


class ModelDefinitionRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(self, tenant_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
        definition_id = uuid7()
        row = await self._db.fetchrow(
            """
            INSERT INTO model_definition
                (definition_id, tenant_id, model_id, product_key, model_version, schema_version, spec)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
            RETURNING *
            """,
            definition_id,
            tenant_id,
            payload["model_id"],
            payload["product_key"],
            payload["model_version"],
            payload["schema_version"],
            {
                "properties": payload.get("properties", []),
                "events": payload.get("events", []),
                "services": payload.get("services", []),
            },
        )
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, definition_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM model_definition WHERE tenant_id=$1 AND definition_id=$2",
            tenant_id,
            definition_id,
        )
        return dict(row) if row else None

    async def get_version(self, tenant_id: UUID, model_id: str, model_version: str | None) -> dict[str, Any] | None:
        if model_version:
            row = await self._db.fetchrow(
                """
                SELECT * FROM model_definition
                WHERE tenant_id=$1 AND model_id=$2 AND model_version=$3
                """,
                tenant_id,
                model_id,
                model_version,
            )
        else:
            row = await self._db.fetchrow(
                """
                SELECT * FROM model_definition
                WHERE tenant_id=$1 AND model_id=$2 AND status='PUBLISHED'
                ORDER BY created_at DESC LIMIT 1
                """,
                tenant_id,
                model_id,
            )
        return dict(row) if row else None

    async def latest(self, tenant_id: UUID, model_id: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM model_definition WHERE tenant_id=$1 AND model_id=$2
            ORDER BY created_at DESC LIMIT 1
            """,
            tenant_id,
            model_id,
        )
        return dict(row) if row else None

    async def list_versions(self, tenant_id: UUID, model_id: str) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM model_definition WHERE tenant_id=$1 AND model_id=$2
            ORDER BY created_at DESC
            """,
            tenant_id,
            model_id,
        )
        return [dict(row) for row in rows]

    async def list_models(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT DISTINCT ON (model_id) *
                FROM model_definition
                WHERE tenant_id=$1 AND (created_at, model_id) < ($2::timestamptz, $3)
                ORDER BY model_id, created_at DESC
                """,
                tenant_id,
                parse_cursor_time(cursor_data["createdAt"]),
                cursor_data["modelId"],
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT DISTINCT ON (model_id) *
                FROM model_definition WHERE tenant_id=$1
                ORDER BY model_id, created_at DESC
                """,
                tenant_id,
            )
        items = [dict(row) for row in rows]
        items.sort(key=lambda item: (item["created_at"], item["model_id"]), reverse=True)
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "modelId": last["model_id"]})

    async def publish(self, tenant_id: UUID, definition_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE model_definition
            SET status='PUBLISHED', published_at=now()
            WHERE tenant_id=$1 AND definition_id=$2 AND status<>'PUBLISHED'
            RETURNING *
            """,
            tenant_id,
            definition_id,
        )
        return dict(row) if row else None

    async def deprecate_previous(self, tenant_id: UUID, model_id: str, keep_definition_id: UUID) -> None:
        await self._db.execute(
            """
            UPDATE model_definition SET status='DEPRECATED'
            WHERE tenant_id=$1 AND model_id=$2 AND definition_id<>$3 AND status='PUBLISHED'
            """,
            tenant_id,
            model_id,
            keep_definition_id,
        )

    async def delete_versions(self, tenant_id: UUID, model_id: str, model_version: str | None = None) -> int:
        if model_version:
            result = await self._db.execute(
                """
                DELETE FROM model_definition
                WHERE tenant_id=$1 AND model_id=$2 AND model_version=$3
                """,
                tenant_id,
                model_id,
                model_version,
            )
        else:
            result = await self._db.execute(
                "DELETE FROM model_definition WHERE tenant_id=$1 AND model_id=$2",
                tenant_id,
                model_id,
            )
        return int(result.rsplit(" ", 1)[-1])

    async def count_active_mappings(self, tenant_id: UUID, model_id: str) -> int:
        value = await self._db.fetchval(
            """
            SELECT COUNT(*) FROM mapping
            WHERE tenant_id=$1 AND model_id=$2 AND status IN ('DRAFT','ACTIVE')
            """,
            tenant_id,
            model_id,
        )
        return int(value or 0)


class MappingRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(self, tenant_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
        mapping_id = payload.get("mapping_id") or uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO mapping
                    (mapping_id, tenant_id, mapping_key, mapping_version, model_id, scope, rules, status)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                RETURNING *
                """,
                mapping_id,
                tenant_id,
                payload["mapping_key"],
                payload["mapping_version"],
                payload["model_id"],
                payload["scope"],
                payload["rules"],
                payload.get("status", "DRAFT"),
            )
        except asyncpg.UniqueViolationError as exc:
            raise AppError(
                ErrorCode.MAPPING_CONFLICT,
                "映射版本已存在且不可变",
                details={"mappingKey": payload["mapping_key"], "mappingVersion": payload["mapping_version"]},
            ) from exc
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, mapping_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM mapping WHERE tenant_id=$1 AND mapping_id=$2", tenant_id, mapping_id
        )
        return dict(row) if row else None

    async def get_active_by_key(self, tenant_id: UUID, mapping_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM mapping
            WHERE tenant_id=$1 AND mapping_key=$2 AND status='ACTIVE'
            ORDER BY created_at DESC LIMIT 1
            """,
            tenant_id,
            mapping_key,
        )
        return dict(row) if row else None

    async def get_for_scope(
        self, tenant_id: UUID, mapping_id: UUID | None, device_id: UUID | None
    ) -> dict[str, Any] | None:
        if mapping_id:
            return await self.get(tenant_id, mapping_id)
        if device_id:
            row = await self._db.fetchrow(
                """
                SELECT * FROM mapping
                WHERE tenant_id=$1 AND status='ACTIVE' AND scope->>'device_id' = $2
                ORDER BY created_at DESC LIMIT 1
                """,
                tenant_id,
                str(device_id),
            )
            return dict(row) if row else None
        return None

    async def list_mappings(
        self, tenant_id: UUID, cursor: str | None, limit: int | None, model_id: str | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        clauses = ["tenant_id=$1"]
        args: list[Any] = [tenant_id]
        if model_id:
            args.append(model_id)
            clauses.append(f"model_id=${len(args)}")
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["createdAt"]), UUID(cursor_data["id"])])
            clauses.append(f"(created_at, mapping_id) < (${len(args) - 1}::timestamptz, ${len(args)}::uuid)")
        args.append(size + 1)
        sql = (
            "SELECT * FROM mapping WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY created_at DESC, mapping_id DESC LIMIT ${len(args)}"
        )
        rows = await self._db.fetch(sql, *args)
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last["mapping_id"])})

    async def delete_draft(self, tenant_id: UUID, mapping_id: UUID) -> bool:
        result = await self._db.execute(
            """
            DELETE FROM mapping WHERE tenant_id=$1 AND mapping_id=$2 AND status='DRAFT'
            """,
            tenant_id,
            mapping_id,
        )
        return result.endswith("1")

    async def activate(self, tenant_id: UUID, mapping_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE mapping SET status='ACTIVE', updated_at=now()
            WHERE tenant_id=$1 AND mapping_id=$2 AND status IN ('DRAFT','ACTIVE')
            RETURNING *
            """,
            tenant_id,
            mapping_id,
        )
        return dict(row) if row else None

    async def deactivate_others(self, tenant_id: UUID, mapping_key: str, keep_id: UUID) -> None:
        await self._db.execute(
            """
            UPDATE mapping SET status='DEPRECATED', updated_at=now()
            WHERE tenant_id=$1 AND mapping_key=$2 AND mapping_id<>$3 AND status='ACTIVE'
            """,
            tenant_id,
            mapping_key,
            keep_id,
        )

    async def get_dictionary(self, tenant_id: UUID, name: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT entries FROM mapping_dictionary WHERE tenant_id=$1 AND name=$2
            ORDER BY version DESC LIMIT 1
            """,
            tenant_id,
            name,
        )
        return dict(row) if row else None

    async def upsert_dictionary(self, tenant_id: UUID, name: str, version: str, entries: dict[str, str]) -> None:
        await self._db.execute(
            """
            INSERT INTO mapping_dictionary (tenant_id, name, version, entries) VALUES ($1,$2,$3,$4)
            ON CONFLICT (tenant_id, name, version) DO UPDATE SET entries=EXCLUDED.entries
            """,
            tenant_id,
            name,
            version,
            entries,
        )


class PendingGovernanceRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def add(
        self,
        tenant_id: UUID,
        *,
        kind: str,
        mapping_id: UUID | None,
        device_id: UUID | None,
        source_path: str | None,
        raw_value: str | None,
    ) -> UUID:
        pending_id = uuid7()
        await self._db.execute(
            """
            INSERT INTO pending_governance
                (pending_id, tenant_id, mapping_id, device_id, kind, source_path, raw_value)
            VALUES ($1,$2,$3,$4,$5,$6,$7)
            """,
            pending_id,
            tenant_id,
            mapping_id,
            device_id,
            kind,
            source_path,
            raw_value,
        )
        return pending_id

    async def list_open(self, tenant_id: UUID, limit: int = 100) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM pending_governance
            WHERE tenant_id=$1 AND resolved_at IS NULL
            ORDER BY created_at DESC LIMIT $2
            """,
            tenant_id,
            limit,
        )
        return [dict(row) for row in rows]

    async def resolve(self, tenant_id: UUID, pending_id: UUID) -> bool:
        result = await self._db.execute(
            """
            UPDATE pending_governance SET resolved_at=now()
            WHERE tenant_id=$1 AND pending_id=$2 AND resolved_at IS NULL
            """,
            tenant_id,
            pending_id,
        )
        return result.endswith("1")


class DriverRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create_driver(self, payload: dict[str, Any]) -> dict[str, Any]:
        driver_id = uuid7()
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO driver (driver_id, driver_key, protocol, compatibility, signature)
                VALUES ($1,$2,$3,$4,$5)
                RETURNING *
                """,
                driver_id,
                payload["driver_key"],
                payload["protocol"],
                payload.get("compatibility", {}),
                payload.get("signature", {}),
            )
        except asyncpg.UniqueViolationError as exc:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动 key 已存在",
                details={"driverKey": payload["driver_key"]},
            ) from exc
        assert row is not None
        return dict(row)

    async def get(self, driver_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM driver WHERE driver_id=$1", driver_id)
        return dict(row) if row else None

    async def get_by_key(self, driver_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM driver WHERE driver_key=$1", driver_key)
        return dict(row) if row else None

    async def list_drivers(self, cursor: str | None, limit: int | None) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM driver WHERE (created_at, driver_id) < ($1::timestamptz, $2::uuid)
                ORDER BY created_at DESC, driver_id DESC LIMIT $3
                """,
                parse_cursor_time(cursor_data["createdAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                "SELECT * FROM driver ORDER BY created_at DESC, driver_id DESC LIMIT $1", size + 1
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last["driver_id"])})

    async def get_version(self, driver_id: UUID, version: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM driver_version WHERE driver_id=$1 AND version=$2", driver_id, version
        )
        return dict(row) if row else None

    async def list_versions(self, driver_id: UUID) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            "SELECT * FROM driver_version WHERE driver_id=$1 ORDER BY created_at DESC", driver_id
        )
        return [dict(row) for row in rows]

    async def add_version(self, driver_id: UUID, manifest: dict[str, Any]) -> dict[str, Any]:
        try:
            row = await self._db.fetchrow(
                """
                INSERT INTO driver_version (driver_id, version, manifest, runtime)
                VALUES ($1,$2,$3,$4) RETURNING *
                """,
                driver_id,
                manifest["version"],
                manifest,
                manifest["runtime"],
            )
        except asyncpg.UniqueViolationError as exc:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动版本不可变，已存在",
                details={"driverId": str(driver_id), "version": manifest["version"]},
            ) from exc
        assert row is not None
        return dict(row)

    async def set_current_version(self, driver_id: UUID, version: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE driver SET current_version=$2, updated_at=now()
            WHERE driver_id=$1 RETURNING *
            """,
            driver_id,
            version,
        )
        return dict(row) if row else None

    async def record_instance(
        self, driver_id: UUID, version: str, cell_id: str, state: str, health: dict[str, Any]
    ) -> UUID:
        instance_id = uuid7()
        await self._db.execute(
            """
            INSERT INTO driver_instance (instance_id, driver_id, version, cell_id, state, last_health)
            VALUES ($1,$2,$3,$4,$5,$6)
            """,
            instance_id,
            driver_id,
            version,
            cell_id,
            state,
            health,
        )
        return instance_id

    # ------------------------------------------------------- driver runtime
    async def create_instance(
        self,
        driver_id: UUID,
        version: str,
        cell_id: str,
        state: str,
        *,
        instance_id: UUID | None = None,
        image_digest: str | None = None,
        ipc_socket: str | None = None,
        last_health: dict[str, Any] | None = None,
        init_config: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO driver_instance
                (instance_id, driver_id, version, cell_id, state, image_digest,
                 ipc_socket, last_health, init_config)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            RETURNING *
            """,
            instance_id or uuid7(),
            driver_id,
            version,
            cell_id,
            state,
            image_digest,
            ipc_socket,
            last_health,
            init_config,
        )
        assert row is not None
        return dict(row)

    async def get_instance(self, instance_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM driver_instance WHERE instance_id=$1", instance_id)
        return dict(row) if row else None

    async def list_instances(
        self,
        *,
        driver_id: UUID | None = None,
        cell_id: str | None = None,
        state: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        args: list[Any] = []
        if driver_id is not None:
            args.append(driver_id)
            clauses.append(f"driver_id=${len(args)}")
        if cell_id:
            args.append(cell_id)
            clauses.append(f"cell_id=${len(args)}")
        if state:
            args.append(state)
            clauses.append(f"state=${len(args)}")
        args.append(page_size(limit))
        where = f"WHERE {' AND '.join(clauses)} " if clauses else ""
        rows = await self._db.fetch(
            f"SELECT * FROM driver_instance {where}ORDER BY started_at DESC LIMIT ${len(args)}",
            *args,
        )
        return [dict(row) for row in rows]

    async def update_instance(self, instance_id: UUID, **fields: Any) -> dict[str, Any] | None:
        allowed = {
            "state",
            "restart_count",
            "image_digest",
            "ipc_socket",
            "container_id",
            "init_config",
            "last_health",
            "last_error",
            "stopped_at",
        }
        sets: list[str] = []
        args: list[Any] = [instance_id]
        for key, value in fields.items():
            if key not in allowed:
                continue
            args.append(value)
            sets.append(f"{key}=${len(args)}")
        if not sets:
            return await self.get_instance(instance_id)
        sets.append("updated_at=now()")
        row = await self._db.fetchrow(
            f"UPDATE driver_instance SET {', '.join(sets)} WHERE instance_id=$1 RETURNING *",
            *args,
        )
        return dict(row) if row else None

    async def record_health(
        self,
        instance_id: UUID,
        driver_id: UUID,
        state: str,
        metrics: dict[str, Any],
        *,
        restarts: int = 0,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO driver_health (instance_id, driver_id, state, metrics, restarts)
            VALUES ($1,$2,$3,$4,$5) RETURNING *
            """,
            instance_id,
            driver_id,
            state,
            metrics,
            restarts,
        )
        assert row is not None
        await self._db.execute(
            """
            UPDATE driver_instance
            SET last_health=$2, restart_count=GREATEST(restart_count, $3), updated_at=now()
            WHERE instance_id=$1
            """,
            instance_id,
            metrics,
            restarts,
        )
        return dict(row)

    async def list_health(self, instance_id: UUID, *, limit: int | None = None) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM driver_health WHERE instance_id=$1
            ORDER BY ts DESC LIMIT $2
            """,
            instance_id,
            page_size(limit),
        )
        return [dict(row) for row in rows]

    async def count_instances(self, cell_id: str) -> int:
        value = await self._db.fetchval(
            """
            SELECT count(*) FROM driver_instance
            WHERE cell_id=$1 AND state NOT IN ('STOPPED','FAILED')
            """,
            cell_id,
        )
        return int(value or 0)

    async def list_driver_devices(
        self,
        driver_id: UUID,
        *,
        states: tuple[str, ...] | None = None,
        cell_id: str | None = None,
        limit: int = 1000,
    ) -> list[dict[str, Any]]:
        """列出绑定到某驱动的设备；``device.status`` 由 lifecycle-service 唯一写入，这里只读。"""
        args: list[Any] = [driver_id]
        clauses = ["driver_id=$1", "deleted_at IS NULL"]
        if states:
            args.append(list(states))
            clauses.append(f"status = ANY(${len(args)}::text[])")
        if cell_id:
            args.append(cell_id)
            clauses.append(f"cell_id=${len(args)}")
        args.append(max(1, int(limit)))
        rows = await self._db.fetch(
            f"""
            SELECT tenant_id, device_id, device_key, driver_id, cell_id, status,
                   model_id, last_error
            FROM device WHERE {" AND ".join(clauses)}
            ORDER BY device_id LIMIT ${len(args)}
            """,
            *args,
        )
        return [dict(row) for row in rows]


class ConfigVersionRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def publish(
        self,
        tenant_id: UUID,
        *,
        version: str,
        scope: dict[str, Any],
        payload: dict[str, Any],
        signature: str,
        status: str,
    ) -> dict[str, Any]:
        revision = (
            await self._db.fetchval(
                "SELECT COALESCE(MAX(revision), 0) + 1 FROM config_version WHERE tenant_id=$1 AND version=$2",
                tenant_id,
                version,
            )
        ) or 1
        row = await self._db.fetchrow(
            """
            INSERT INTO config_version
                (version_id, tenant_id, version, revision, scope, payload, status, signature, published_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8, now())
            RETURNING *
            """,
            uuid7(),
            tenant_id,
            version,
            revision,
            scope,
            payload,
            status,
            signature,
        )
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID, version_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM config_version WHERE tenant_id=$1 AND version_id=$2",
            tenant_id,
            version_id,
        )
        return dict(row) if row else None

    async def latest(self, tenant_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM config_version WHERE tenant_id=$1 AND status IN ('ACTIVE','CANARY')
            ORDER BY created_at DESC LIMIT 1
            """,
            tenant_id,
        )
        return dict(row) if row else None

    async def list_versions(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM config_version
                WHERE tenant_id=$1 AND (created_at, version_id) < ($2::timestamptz, $3::uuid)
                ORDER BY created_at DESC, version_id DESC LIMIT $4
                """,
                tenant_id,
                parse_cursor_time(cursor_data["createdAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                """
                SELECT * FROM config_version WHERE tenant_id=$1
                ORDER BY created_at DESC, version_id DESC LIMIT $2
                """,
                tenant_id,
                size + 1,
            )
        items = [dict(row) for row in rows]
        if len(items) <= size:
            return items, None
        page = items[:size]
        last = page[-1]
        return page, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last["version_id"])})

    async def mark_rolled_back(self, tenant_id: UUID, version_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE config_version SET status='ROLLED_BACK'
            WHERE tenant_id=$1 AND version_id=$2 RETURNING *
            """,
            tenant_id,
            version_id,
        )
        return dict(row) if row else None

    async def previous_active(self, tenant_id: UUID, version: str, revision: int) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            SELECT * FROM config_version
            WHERE tenant_id=$1 AND version=$2 AND revision < $3 AND status='ACTIVE'
            ORDER BY revision DESC LIMIT 1
            """,
            tenant_id,
            version,
            revision,
        )
        return dict(row) if row else None


class ConfigDeliveryRepository:
    """配置下发记录：设备/边缘代理每次拉取期望配置的投递凭证。"""

    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def record(
        self,
        tenant_id: UUID,
        *,
        target_type: str,
        target_id: str,
        version_id: UUID,
        version: str,
        revision: int,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO config_delivery
                (delivery_id, tenant_id, target_type, target_id, version_id,
                 version, revision, delivered_at, created_at, updated_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7, now(), now(), now())
            ON CONFLICT (tenant_id, target_type, target_id, version_id, revision)
            DO UPDATE SET delivered_at=now(), updated_at=now()
            RETURNING *
            """,
            uuid7(),
            tenant_id,
            target_type,
            target_id,
            version_id,
            version,
            revision,
        )
        assert row is not None
        return dict(row)


class SubscriptionRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(self, tenant_id: UUID, filter_: dict[str, Any], target: dict[str, Any]) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO subscription (subscription_id, tenant_id, filter, target)
            VALUES ($1,$2,$3,$4) RETURNING *
            """,
            uuid7(),
            tenant_id,
            filter_,
            target,
        )
        assert row is not None
        return dict(row)

    async def list(self, tenant_id: UUID) -> list[dict[str, Any]]:
        rows = await self._db.fetch("SELECT * FROM subscription WHERE tenant_id=$1 ORDER BY created_at DESC", tenant_id)
        return [dict(row) for row in rows]

    async def get(self, tenant_id: UUID, subscription_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM subscription WHERE tenant_id=$1 AND subscription_id=$2",
            tenant_id,
            subscription_id,
        )
        return dict(row) if row else None

    async def delete(self, tenant_id: UUID, subscription_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM subscription WHERE tenant_id=$1 AND subscription_id=$2",
            tenant_id,
            subscription_id,
        )
        return result.endswith("1")

    async def advance_cursor(self, tenant_id: UUID, subscription_id: UUID, cursor: str) -> None:
        await self._db.execute(
            """
            UPDATE subscription SET cursor=$3, updated_at=now()
            WHERE tenant_id=$1 AND subscription_id=$2
            """,
            tenant_id,
            subscription_id,
            cursor,
        )

    async def matching(self, tenant_id: UUID, event_type: str, level: str) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT * FROM subscription
            WHERE tenant_id=$1
              AND (filter->'eventTypes' IS NULL OR filter->'eventTypes' = '[]'::jsonb
                   OR filter->'eventTypes' ? $2)
              AND (filter->'levels' IS NULL OR filter->'levels' = '[]'::jsonb
                   OR filter->'levels' ? $3)
            """,
            tenant_id,
            event_type,
            level,
        )
        return [dict(row) for row in rows]


class MaskingPolicyRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def upsert(self, tenant_id: UUID, field: str, level: str, strategy: str, roles: list[str]) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO masking_policy (policy_id, tenant_id, field, level, strategy, roles)
            VALUES ($1,$2,$3,$4,$5,$6)
            ON CONFLICT (tenant_id, field) DO UPDATE
              SET level=EXCLUDED.level, strategy=EXCLUDED.strategy, roles=EXCLUDED.roles
            RETURNING *
            """,
            uuid7(),
            tenant_id,
            field,
            level,
            strategy,
            roles,
        )
        assert row is not None
        return dict(row)

    async def list(self, tenant_id: UUID) -> list[dict[str, Any]]:
        rows = await self._db.fetch("SELECT * FROM masking_policy WHERE tenant_id=$1 ORDER BY field", tenant_id)
        return [dict(row) for row in rows]


class CellRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def upsert(
        self, cell_id: str, region: str, endpoint: dict[str, Any], capacity: dict[str, Any]
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO cell (cell_id, region, endpoint, capacity) VALUES ($1,$2,$3,$4)
            ON CONFLICT (cell_id) DO UPDATE
              SET region=EXCLUDED.region, endpoint=EXCLUDED.endpoint, capacity=EXCLUDED.capacity,
                  updated_at=now()
            RETURNING *
            """,
            cell_id,
            region,
            endpoint,
            capacity,
        )
        assert row is not None
        return dict(row)

    async def get(self, cell_id: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM cell WHERE cell_id=$1", cell_id)
        return dict(row) if row else None

    async def list(self, region: str | None = None) -> list[dict[str, Any]]:
        if region:
            rows = await self._db.fetch("SELECT * FROM cell WHERE region=$1 ORDER BY cell_id", region)
        else:
            rows = await self._db.fetch("SELECT * FROM cell ORDER BY cell_id")
        return [dict(row) for row in rows]

    async def set_status(self, cell_id: str, status: str, *, bump_epoch: bool = False) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE cell SET status=$2, epoch = epoch + CASE WHEN $3 THEN 1 ELSE 0 END, updated_at=now()
            WHERE cell_id=$1 RETURNING *
            """,
            cell_id,
            status,
            bump_epoch,
        )
        return dict(row) if row else None


class TenantRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(self, payload: dict[str, Any]) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO tenant (tenant_id, name, status, quotas) VALUES ($1,$2,$3,$4)
            RETURNING *
            """,
            uuid7(),
            payload["name"],
            payload.get("status", "ACTIVE"),
            payload.get("quotas", {}),
        )
        assert row is not None
        return dict(row)

    async def get(self, tenant_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM tenant WHERE tenant_id=$1", tenant_id)
        return dict(row) if row else None

    async def list(self) -> list[dict[str, Any]]:
        rows = await self._db.fetch("SELECT * FROM tenant ORDER BY created_at DESC")
        return [dict(row) for row in rows]

    async def update(
        self,
        tenant_id: UUID,
        *,
        name: str | None,
        status: str | None,
        quotas: dict[str, Any] | None,
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE tenant SET
              name=COALESCE($2, name),
              status=COALESCE($3, status),
              quotas=COALESCE($4, quotas),
              updated_at=now()
            WHERE tenant_id=$1 RETURNING *
            """,
            tenant_id,
            name,
            status,
            quotas,
        )
        return dict(row) if row else None

    async def count_devices(self, tenant_id: UUID) -> int:
        value = await self._db.fetchval(
            "SELECT COUNT(*) FROM device WHERE tenant_id=$1 AND deleted_at IS NULL", tenant_id
        )
        return int(value or 0)

    async def delete(self, tenant_id: UUID) -> bool:
        result = await self._db.execute("DELETE FROM tenant WHERE tenant_id=$1", tenant_id)
        return result.endswith("1")


class ApiCredentialRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    async def create(
        self,
        access_key: str,
        tenant_id: UUID,
        actor: str,
        secret_hash: str,
        roles: list[str],
        scopes: list[str],
        *,
        description: str | None = None,
        expires_at: Any | None = None,
    ) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO api_credential
                (access_key, tenant_id, actor, secret_hash, roles, scopes, description, expires_at)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8) RETURNING *
            """,
            access_key,
            tenant_id,
            actor,
            secret_hash,
            roles,
            scopes,
            description,
            expires_at,
        )
        assert row is not None
        return dict(row)

    async def get(self, access_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM api_credential WHERE access_key=$1", access_key)
        return dict(row) if row else None

    async def get_for_tenant(self, tenant_id: UUID, access_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM api_credential WHERE tenant_id=$1 AND access_key=$2",
            tenant_id,
            access_key,
        )
        return dict(row) if row else None

    async def list_for_tenant(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        args: list[Any] = [tenant_id]
        clauses = ["tenant_id=$1"]
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["createdAt"]), str(cursor_data["id"])])
            clauses.append(f"(created_at, access_key) < (${len(args) - 1}::timestamptz, ${len(args)}::text)")
        args.append(size + 1)
        sql = (
            "SELECT * FROM api_credential WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY created_at DESC, access_key DESC LIMIT ${len(args)}"
        )
        rows = [dict(row) for row in await self._db.fetch(sql, *args)]
        if len(rows) <= size:
            return rows, None
        page_rows = rows[:size]
        last = page_rows[-1]
        return page_rows, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": last["access_key"]})

    async def revoke(self, tenant_id: UUID, access_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE api_credential SET revoked_at=now()
            WHERE tenant_id=$1 AND access_key=$2 AND revoked_at IS NULL
            RETURNING *
            """,
            tenant_id,
            access_key,
        )
        return dict(row) if row else None

    async def set_disabled(self, tenant_id: UUID, access_key: str, *, disabled: bool) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE api_credential
            SET disabled_at = CASE WHEN $3 THEN now() ELSE NULL END
            WHERE tenant_id=$1 AND access_key=$2 AND revoked_at IS NULL
            RETURNING *
            """,
            tenant_id,
            access_key,
            disabled,
        )
        return dict(row) if row else None

    async def mark_rotated(
        self,
        tenant_id: UUID,
        access_key: str,
        *,
        expires_at: Any,
        replaced_by: str,
    ) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE api_credential
            SET rotated_at=now(), expires_at=$3, replaced_by=$4
            WHERE tenant_id=$1 AND access_key=$2 AND revoked_at IS NULL
            RETURNING *
            """,
            tenant_id,
            access_key,
            expires_at,
            replaced_by,
        )
        return dict(row) if row else None
