"""设备目录仓储：vendor / device_model / device / tag / lease / 导入任务。"""

from __future__ import annotations

import ipaddress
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


def _device_row(row: asyncpg.Record | None) -> dict[str, Any] | None:
    if row is None:
        return None
    data = dict(row)
    data["labels"] = data.get("labels") or {}
    if data.get("ip") is not None:
        data["ip"] = str(data["ip"])
    return data


def _to_inet(value: str | None) -> Any:
    if not value:
        return None
    return ipaddress.ip_address(value)


class DeviceRegistryRepository:
    def __init__(self, db: Postgres) -> None:
        self._db = db

    # ---------------------------------------------------------------- vendor
    async def create_vendor(self, tenant_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
        vendor_id = uuid7()
        row = await self._db.fetchrow(
            """
            INSERT INTO vendor (vendor_id, tenant_id, name, contact, sdk_version, license_terms,
                                protocols, compatibility)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING *
            """,
            vendor_id,
            tenant_id,
            payload["name"],
            payload.get("contact"),
            payload.get("sdk_version"),
            payload.get("license_terms"),
            payload.get("protocols", []),
            payload.get("compatibility", {}),
        )
        assert row is not None
        return dict(row)

    async def get_vendor(self, tenant_id: UUID, vendor_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM vendor WHERE tenant_id=$1 AND vendor_id=$2", tenant_id, vendor_id)
        return dict(row) if row else None

    async def delete_vendor(self, tenant_id: UUID, vendor_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM vendor WHERE tenant_id=$1 AND vendor_id=$2", tenant_id, vendor_id
        )
        return result.endswith("1")

    async def count_device_models(self, tenant_id: UUID, vendor_id: UUID) -> int:
        value = await self._db.fetchval(
            "SELECT COUNT(*) FROM device_model WHERE tenant_id=$1 AND vendor_id=$2", tenant_id, vendor_id
        )
        return int(value or 0)

    async def list_vendors(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        if cursor_data:
            rows = await self._db.fetch(
                """
                SELECT * FROM vendor
                WHERE tenant_id=$1 AND (created_at, vendor_id) < ($2::timestamptz, $3::uuid)
                ORDER BY created_at DESC, vendor_id DESC LIMIT $4
                """,
                tenant_id,
                parse_cursor_time(cursor_data["createdAt"]),
                UUID(cursor_data["id"]),
                size + 1,
            )
        else:
            rows = await self._db.fetch(
                "SELECT * FROM vendor WHERE tenant_id=$1 ORDER BY created_at DESC, vendor_id DESC LIMIT $2",
                tenant_id,
                size + 1,
            )
        return self._paginate([dict(r) for r in rows], size)

    # --------------------------------------------------------- device_model
    async def create_device_model(self, tenant_id: UUID, payload: dict[str, Any]) -> dict[str, Any]:
        model_id = uuid7()
        row = await self._db.fetchrow(
            """
            INSERT INTO device_model (model_id, tenant_id, vendor_id, name, device_type, protocol,
                                      capabilities, firmware_range, model_version)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING *
            """,
            model_id,
            tenant_id,
            payload["vendor_id"],
            payload["name"],
            payload["device_type"],
            payload["protocol"],
            payload.get("capabilities", []),
            payload.get("firmware_range"),
            payload["model_version"],
        )
        assert row is not None
        return dict(row)

    async def list_device_models(
        self, tenant_id: UUID, vendor_id: UUID | None, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        clauses = ["tenant_id=$1"]
        args: list[Any] = [tenant_id]
        if vendor_id:
            args.append(vendor_id)
            clauses.append(f"vendor_id=${len(args)}")
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["createdAt"]), UUID(cursor_data["id"])])
            clauses.append(f"(created_at, model_id) < (${len(args) - 1}::timestamptz, ${len(args)}::uuid)")
        args.append(size + 1)
        sql = (
            "SELECT * FROM device_model WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY created_at DESC, model_id DESC LIMIT ${len(args)}"
        )
        rows = await self._db.fetch(sql, *args)
        return self._paginate([dict(r) for r in rows], size)

    async def get_device_model(self, tenant_id: UUID, model_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM device_model WHERE tenant_id=$1 AND model_id=$2", tenant_id, model_id
        )
        return dict(row) if row else None

    async def delete_device_model(self, tenant_id: UUID, model_id: UUID) -> bool:
        result = await self._db.execute(
            "DELETE FROM device_model WHERE tenant_id=$1 AND model_id=$2", tenant_id, model_id
        )
        return result.endswith("1")

    async def count_devices_for_model(self, tenant_id: UUID, model_id: UUID) -> int:
        value = await self._db.fetchval(
            "SELECT COUNT(*) FROM device WHERE tenant_id=$1 AND model_id=$2 AND deleted_at IS NULL",
            tenant_id,
            model_id,
        )
        return int(value or 0)

    # -------------------------------------------------------------- device
    async def create_device(self, tenant_id: UUID, payload: dict[str, Any], cell_id: str) -> dict[str, Any]:
        row = await self._db.fetchrow(
            """
            INSERT INTO device (device_id, device_key, tenant_id, driver_id, model_id, mapping_id,
                                site_id, room_id, asset_id, firmware_version, cell_id, status, epoch,
                                install_location, ip, contact, labels, heartbeat_interval_s)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'REGISTERED',0,$12,$13::inet,$14,$15,60)
            RETURNING *
            """,
            payload["device_id"],
            payload["device_key"],
            tenant_id,
            payload["driver_id"],
            payload["model_id"],
            payload.get("mapping_id"),
            payload.get("site_id"),
            payload.get("room_id"),
            payload.get("asset_id"),
            payload.get("firmware_version"),
            cell_id,
            payload.get("install_location"),
            _to_inet(payload.get("ip")),
            payload.get("contact"),
            payload.get("labels", {}),
        )
        assert row is not None
        return _device_row(row)  # type: ignore[return-value]

    async def get_device(
        self, tenant_id: UUID, device_id: UUID, *, include_deleted: bool = False
    ) -> dict[str, Any] | None:
        clause = "" if include_deleted else " AND deleted_at IS NULL"
        row = await self._db.fetchrow(
            f"SELECT * FROM device WHERE tenant_id=$1 AND device_id=$2{clause}", tenant_id, device_id
        )
        return _device_row(row)

    async def get_device_by_key(self, tenant_id: UUID, device_key: str) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM device WHERE tenant_id=$1 AND device_key=$2", tenant_id, device_key
        )
        return _device_row(row)

    async def list_devices(
        self,
        tenant_id: UUID,
        *,
        status: str | None,
        site_id: UUID | None,
        cell_id: str | None,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        size = page_size(limit)
        cursor_data = decode_cursor(cursor)
        clauses = ["tenant_id=$1", "deleted_at IS NULL"]
        args: list[Any] = [tenant_id]
        if status:
            args.append(status)
            clauses.append(f"status=${len(args)}")
        if site_id:
            args.append(site_id)
            clauses.append(f"site_id=${len(args)}")
        if cell_id:
            args.append(cell_id)
            clauses.append(f"cell_id=${len(args)}")
        if cursor_data:
            args.extend([parse_cursor_time(cursor_data["createdAt"]), UUID(cursor_data["id"])])
            clauses.append(f"(created_at, device_id) < (${len(args) - 1}::timestamptz, ${len(args)}::uuid)")
        args.append(size + 1)
        sql = (
            "SELECT * FROM device WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY created_at DESC, device_id DESC LIMIT ${len(args)}"
        )
        rows = await self._db.fetch(sql, *args)
        return self._paginate([_device_row(r) for r in rows], size)

    async def update_device(
        self, tenant_id: UUID, device_id: UUID, fields: dict[str, Any], *, expected_epoch: int | None = None
    ) -> dict[str, Any] | None:
        allowed = {
            "device_key",
            "driver_id",
            "model_id",
            "mapping_id",
            "site_id",
            "room_id",
            "asset_id",
            "firmware_version",
            "install_location",
            "ip",
            "contact",
            "labels",
            "replaced_by",
            "replaced_at",
        }
        sets: list[str] = []
        args: list[Any] = [tenant_id, device_id]
        for key, value in fields.items():
            if key not in allowed:
                continue
            if key == "ip":
                args.append(_to_inet(value))
                sets.append(f"ip=${len(args)}::inet")
            elif key == "labels":
                args.append(value)
                sets.append(f"labels=${len(args)}")
            else:
                args.append(value)
                sets.append(f"{key}=${len(args)}")
        if not sets:
            return await self.get_device(tenant_id, device_id)
        sets.append("updated_at=now()")
        sql = f"UPDATE device SET {', '.join(sets)} WHERE tenant_id=$1 AND device_id=$2"
        if expected_epoch is not None:
            args.append(expected_epoch)
            sql += f" AND epoch <= ${len(args)}"
        sql += " RETURNING *"
        row = await self._db.fetchrow(sql, *args)
        return _device_row(row)

    async def soft_delete(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE device SET deleted_at=now(), updated_at=now()
            WHERE tenant_id=$1 AND device_id=$2 AND deleted_at IS NULL
            RETURNING *
            """,
            tenant_id,
            device_id,
        )
        return _device_row(row)

    async def add_tag(self, tenant_id: UUID, device_id: UUID, key: str, value: str) -> None:
        await self._db.execute(
            """
            INSERT INTO device_tag (tenant_id, device_id, key, value) VALUES ($1,$2,$3,$4)
            ON CONFLICT (tenant_id, device_id, key) DO UPDATE SET value=EXCLUDED.value
            """,
            tenant_id,
            device_id,
            key,
            value,
        )

    async def list_tags(self, tenant_id: UUID, device_id: UUID) -> list[dict[str, str]]:
        rows = await self._db.fetch(
            "SELECT key, value FROM device_tag WHERE tenant_id=$1 AND device_id=$2 ORDER BY key",
            tenant_id,
            device_id,
        )
        return [dict(r) for r in rows]

    async def update_tag(self, tenant_id: UUID, device_id: UUID, key: str, value: str) -> bool:
        result = await self._db.execute(
            """
            UPDATE device_tag SET value=$4
            WHERE tenant_id=$1 AND device_id=$2 AND key=$3
            """,
            tenant_id,
            device_id,
            key,
            value,
        )
        return result.endswith("1")

    async def delete_tag(self, tenant_id: UUID, device_id: UUID, key: str) -> bool:
        result = await self._db.execute(
            "DELETE FROM device_tag WHERE tenant_id=$1 AND device_id=$2 AND key=$3",
            tenant_id,
            device_id,
            key,
        )
        return result.endswith("1")

    async def device_versions(self, tenant_id: UUID, device: dict[str, Any]) -> dict[str, Any]:
        driver_version = await self._db.fetchval(
            "SELECT current_version FROM driver WHERE driver_id=$1", device["driver_id"]
        )
        model_version = await self._db.fetchval(
            "SELECT model_version FROM device_model WHERE tenant_id=$1 AND model_id=$2",
            tenant_id,
            device["model_id"],
        )
        mapping_version = None
        if device.get("mapping_id"):
            mapping_version = await self._db.fetchval(
                "SELECT mapping_version FROM mapping WHERE tenant_id=$1 AND mapping_id=$2",
                tenant_id,
                device["mapping_id"],
            )
        return {
            "device_id": device["device_id"],
            "driver_version": driver_version,
            "model_version": model_version,
            "mapping_version": mapping_version,
            "firmware_version": device.get("firmware_version"),
            "config_version": None,
        }

    # --------------------------------------------------------------- lease
    async def upsert_lease(self, tenant_id: UUID, device_id: UUID, cell_id: str, epoch: int) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            INSERT INTO device_lease (tenant_id, device_id, cell_id, epoch, lease_expiry)
            VALUES ($1,$2,$3,$4, now() + interval '24 hours')
            ON CONFLICT (tenant_id, device_id) DO UPDATE
              SET cell_id=EXCLUDED.cell_id, epoch=EXCLUDED.epoch, lease_expiry=EXCLUDED.lease_expiry
              WHERE device_lease.epoch <= EXCLUDED.epoch
            RETURNING *
            """,
            tenant_id,
            device_id,
            cell_id,
            epoch,
        )
        return dict(row) if row else None

    async def get_lease(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            "SELECT * FROM device_lease WHERE tenant_id=$1 AND device_id=$2", tenant_id, device_id
        )
        return dict(row) if row else None

    # ------------------------------------------------------ lifecycle status
    async def update_status(
        self,
        tenant_id: UUID,
        device_id: UUID,
        status: str,
        *,
        epoch: int | None,
        reason: str | None = None,
    ) -> dict[str, Any] | None:
        args: list[Any] = [tenant_id, device_id, status, reason]
        sql = """
            UPDATE device SET status=$3, updated_at=now(), last_error=$4,
                activated_at = CASE WHEN $3 = 'ACTIVE' THEN COALESCE(activated_at, now())
                                    ELSE activated_at END
            WHERE tenant_id=$1 AND device_id=$2 AND deleted_at IS NULL
        """
        if epoch is not None:
            args.append(epoch)
            sql += f" AND epoch <= ${len(args)}"
        sql += " RETURNING *"
        row = await self._db.fetchrow(sql, *args)
        return _device_row(row)

    async def heartbeat(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE device
            SET status = CASE WHEN status IN ('REGISTERED','OFFLINE') THEN 'ACTIVE' ELSE status END,
                activated_at = COALESCE(activated_at, now()),
                last_heartbeat_at = now(),
                updated_at = now()
            WHERE tenant_id=$1 AND device_id=$2 AND deleted_at IS NULL
            RETURNING *
            """,
            tenant_id,
            device_id,
        )
        return _device_row(row)

    async def expired_heartbeats(self, limit: int) -> list[dict[str, Any]]:
        rows = await self._db.fetch(
            """
            SELECT tenant_id, device_id FROM device
            WHERE status IN ('ACTIVE','DEGRADED')
              AND last_heartbeat_at IS NOT NULL
              AND last_heartbeat_at < now() - make_interval(secs => heartbeat_interval_s * 3)
            LIMIT $1
            """,
            limit,
        )
        return [dict(r) for r in rows]

    async def mark_offline(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow(
            """
            UPDATE device SET status='OFFLINE', updated_at=now()
            WHERE tenant_id=$1 AND device_id=$2 AND status IN ('ACTIVE','DEGRADED')
            RETURNING *
            """,
            tenant_id,
            device_id,
        )
        return _device_row(row)

    # ---------------------------------------------------------- import task
    async def create_import_task(self, tenant_id: UUID) -> UUID:
        task_id = uuid7()
        await self._db.execute(
            "INSERT INTO import_task (task_id, tenant_id, status) VALUES ($1,$2,'RUNNING')",
            task_id,
            tenant_id,
        )
        return task_id

    async def update_import_task(
        self, task_id: UUID, *, status: str, total: int, accepted: int, rejected: int, failures: list[dict]
    ) -> None:
        await self._db.execute(
            """
            UPDATE import_task
            SET status=$2, total=$3, accepted=$4, rejected=$5, failures=$6, updated_at=now()
            WHERE task_id=$1
            """,
            task_id,
            status,
            total,
            accepted,
            rejected,
            failures,
        )

    async def get_import_task(self, tenant_id: UUID, task_id: UUID) -> dict[str, Any] | None:
        row = await self._db.fetchrow("SELECT * FROM import_task WHERE tenant_id=$1 AND task_id=$2", tenant_id, task_id)
        return dict(row) if row else None

    # -------------------------------------------------------------- helpers
    @staticmethod
    def _paginate(rows: list[dict[str, Any]], size: int) -> tuple[list[dict[str, Any]], str | None]:
        if len(rows) <= size:
            return rows, None
        page_rows = rows[:size]
        last = page_rows[-1]
        field = "device_id" if "device_id" in last else "model_id" if "model_id" in last else "vendor_id"
        return page_rows, encode_cursor({"createdAt": cursor_time(last["created_at"]), "id": str(last[field])})
