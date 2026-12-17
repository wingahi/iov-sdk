"""device-registry：设备/厂商/型号目录、标签、版本、替换与批量导入（《05》§1.1）。

device-registry 不写生命周期状态；创建时落 ``REGISTERED``，后续状态由 lifecycle-service
唯一写入（§1.6）。所有写操作记录审计。
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from typing import Any
from uuid import UUID

import asyncpg

from iov_sdk.contracts.catalog import DeviceImportRow
from iov_sdk.infra.postgres import Postgres
from iov_sdk.infra.repo import AuditRepository, DeviceRegistryRepository
from iov_sdk.kernel import uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.lifecycle import LifecycleService
from iov_sdk.settings import Settings

CellAssigner = Callable[[UUID], tuple[str, int]]
QuotaCheck = Callable[[UUID], Awaitable[None]]


class RegistryService:
    def __init__(
        self,
        db: Postgres,
        repo: DeviceRegistryRepository,
        audit: AuditRepository,
        lifecycle: LifecycleService,
        settings: Settings,
        *,
        assign_cell: CellAssigner,
        quota_check: QuotaCheck | None = None,
    ) -> None:
        self._db = db
        self._repo = repo
        self._audit = audit
        self._lifecycle = lifecycle
        self._settings = settings
        self._assign_cell = assign_cell
        self._quota_check = quota_check

    # --------------------------------------------------------------- vendor
    async def create_vendor(self, tenant_id: UUID, payload: dict[str, Any], *, actor: str) -> dict[str, Any]:
        row = await self._repo.create_vendor(tenant_id, payload)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="vendor.create",
            target=f"vendor/{row['vendor_id']}",
            result="SUCCESS",
            security_critical=False,
            after={"name": row["name"]},
        )
        return row

    async def list_vendors(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_vendors(tenant_id, cursor, limit)

    async def get_vendor(self, tenant_id: UUID, vendor_id: UUID) -> dict[str, Any]:
        row = await self._repo.get_vendor(tenant_id, vendor_id)
        if row is None:
            raise AppError(ErrorCode.VENDOR_NOT_FOUND, "厂商不存在", details={"vendorId": str(vendor_id)})
        return row

    async def delete_vendor(self, tenant_id: UUID, vendor_id: UUID, *, actor: str) -> None:
        await self.get_vendor(tenant_id, vendor_id)
        used = await self._repo.count_device_models(tenant_id, vendor_id)
        if used:
            raise AppError(
                ErrorCode.VENDOR_IN_USE,
                "厂商下仍有设备型号，需先删除型号",
                details={"vendorId": str(vendor_id), "deviceModels": used},
            )
        await self._repo.delete_vendor(tenant_id, vendor_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="vendor.delete",
            target=f"vendor/{vendor_id}",
            result="SUCCESS",
            security_critical=True,
        )

    # --------------------------------------------------------- device_model
    async def create_device_model(self, tenant_id: UUID, payload: dict[str, Any], *, actor: str) -> dict[str, Any]:
        vendor = await self._repo.get_vendor(tenant_id, payload["vendor_id"])
        if vendor is None:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "vendorId 不存在",
                details={"vendorId": str(payload["vendor_id"])},
            )
        row = await self._repo.create_device_model(tenant_id, payload)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device_model.create",
            target=f"device_model/{row['model_id']}",
            result="SUCCESS",
            security_critical=False,
            after={"name": row["name"], "protocol": row["protocol"]},
        )
        return row

    async def list_device_models(
        self,
        tenant_id: UUID,
        vendor_id: UUID | None,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_device_models(tenant_id, vendor_id, cursor, limit)

    async def delete_device_model(self, tenant_id: UUID, model_id: UUID, *, actor: str) -> None:
        if await self._repo.get_device_model(tenant_id, model_id) is None:
            raise AppError(
                ErrorCode.DEVICE_MODEL_NOT_FOUND,
                "设备型号不存在",
                details={"modelId": str(model_id)},
            )
        used = await self._repo.count_devices_for_model(tenant_id, model_id)
        if used:
            raise AppError(
                ErrorCode.DEVICE_MODEL_IN_USE,
                "设备型号仍被设备引用，需先删除设备",
                details={"modelId": str(model_id), "devices": used},
            )
        await self._repo.delete_device_model(tenant_id, model_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device_model.delete",
            target=f"device_model/{model_id}",
            result="SUCCESS",
            security_critical=True,
        )

    # --------------------------------------------------------------- device
    async def create_device(
        self, tenant_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> tuple[dict[str, Any], bool]:
        """返回 (设备行, 是否新建)。同 deviceId 同参数幂等返回原记录。"""
        device_id = payload.get("device_id") or uuid7()
        payload = {**payload, "device_id": device_id}
        existing = await self._repo.get_device(tenant_id, device_id, include_deleted=True)
        if existing is not None:
            if existing["device_key"] != payload["device_key"]:
                raise AppError(
                    ErrorCode.DEV_DUPLICATE,
                    "deviceId 已存在且参数冲突",
                    details={"deviceId": str(device_id)},
                )
            return existing, False
        by_key = await self._repo.get_device_by_key(tenant_id, payload["device_key"])
        if by_key is not None:
            raise AppError(
                ErrorCode.DEV_DUPLICATE,
                "deviceKey 已存在",
                details={"deviceKey": payload["device_key"]},
            )
        if self._quota_check is not None:
            await self._quota_check(tenant_id)
        cell_id, epoch = self._assign_cell(device_id)
        try:
            row = await self._repo.create_device(tenant_id, payload, cell_id)
        except asyncpg.UniqueViolationError as exc:
            raise AppError(
                ErrorCode.DEV_DUPLICATE,
                "deviceKey 唯一约束冲突",
                details={"deviceKey": payload["device_key"]},
            ) from exc
        if epoch:
            await self._repo.upsert_lease(tenant_id, device_id, cell_id, epoch)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.create",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            after={"deviceKey": row["device_key"], "cellId": cell_id},
        )
        return row, True

    async def get_device(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any]:
        row = await self._repo.get_device(tenant_id, device_id)
        if row is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        return row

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
        return await self._repo.list_devices(
            tenant_id,
            status=status,
            site_id=site_id,
            cell_id=cell_id,
            cursor=cursor,
            limit=limit,
        )

    async def update_device(
        self,
        tenant_id: UUID,
        device_id: UUID,
        fields: dict[str, Any],
        *,
        expected_epoch: int | None,
        actor: str,
    ) -> dict[str, Any]:
        current = await self.get_device(tenant_id, device_id)
        if expected_epoch is not None and int(current.get("epoch", 0)) > expected_epoch:
            raise AppError(
                ErrorCode.CELL_STALE_EPOCH,
                "If-Match epoch 已过期",
                details={
                    "deviceId": str(device_id),
                    "expectedEpoch": expected_epoch,
                    "currentEpoch": int(current["epoch"]),
                },
            )
        row = await self._repo.update_device(tenant_id, device_id, fields, expected_epoch=expected_epoch)
        if row is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.update",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            before={"deviceKey": current["device_key"]},
            after={"changed": sorted(fields.keys())},
        )
        return row

    async def delete_device(self, tenant_id: UUID, device_id: UUID, *, actor: str) -> dict[str, Any]:
        current = await self.get_device(tenant_id, device_id)
        if current["status"] != "RETIRED":
            await self._lifecycle.retire(tenant_id, device_id, reason="deleted", actor=actor)
        row = await self._repo.soft_delete(tenant_id, device_id)
        if row is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.delete",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=True,
        )
        return row

    async def add_tag(
        self, tenant_id: UUID, device_id: UUID, key: str, value: str, *, actor: str
    ) -> list[dict[str, str]]:
        await self.get_device(tenant_id, device_id)
        await self._repo.add_tag(tenant_id, device_id, key, value)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.tag",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            after={"key": key, "value": value},
        )
        return await self._repo.list_tags(tenant_id, device_id)

    async def list_tags(self, tenant_id: UUID, device_id: UUID) -> list[dict[str, str]]:
        await self.get_device(tenant_id, device_id)
        return await self._repo.list_tags(tenant_id, device_id)

    async def update_tag(
        self, tenant_id: UUID, device_id: UUID, key: str, value: str, *, actor: str
    ) -> list[dict[str, str]]:
        await self.get_device(tenant_id, device_id)
        if not await self._repo.update_tag(tenant_id, device_id, key, value):
            raise AppError(ErrorCode.TAG_NOT_FOUND, "标签不存在", details={"key": key})
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.tag.update",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            after={"key": key, "value": value},
        )
        return await self._repo.list_tags(tenant_id, device_id)

    async def delete_tag(self, tenant_id: UUID, device_id: UUID, key: str, *, actor: str) -> list[dict[str, str]]:
        await self.get_device(tenant_id, device_id)
        if not await self._repo.delete_tag(tenant_id, device_id, key):
            raise AppError(ErrorCode.TAG_NOT_FOUND, "标签不存在", details={"key": key})
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.tag.delete",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            before={"key": key},
        )
        return await self._repo.list_tags(tenant_id, device_id)

    async def versions(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any]:
        device = await self.get_device(tenant_id, device_id)
        return await self._repo.device_versions(tenant_id, device)

    async def replace_device(
        self,
        tenant_id: UUID,
        device_id: UUID,
        payload: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        old = await self.get_device(tenant_id, device_id)
        new_device_id = payload.get("new_device_id") or uuid7()
        if new_device_id == device_id:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "newDeviceId 不能与原设备相同")
        new_key = f"{old['device_key']}-r-{str(new_device_id)[-6:]}"
        try:
            async with self._db.transaction() as conn:
                row = await conn.fetchrow(
                    """
                    INSERT INTO device
                        (device_id, device_key, tenant_id, driver_id, model_id, mapping_id, site_id, room_id,
                         asset_id, firmware_version, cell_id, status, epoch, install_location, ip, contact,
                         labels, heartbeat_interval_s)
                    VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,'REGISTERED',0,$12,$13::inet,$14,$15,$16)
                    RETURNING *
                    """,
                    new_device_id,
                    new_key,
                    tenant_id,
                    payload.get("driver_id") or old["driver_id"],
                    payload.get("model_id") or old["model_id"],
                    payload.get("mapping_id") or old.get("mapping_id"),
                    old.get("site_id"),
                    old.get("room_id"),
                    old.get("asset_id"),
                    payload.get("firmware_version") or old.get("firmware_version"),
                    old["cell_id"],
                    old.get("install_location"),
                    old.get("ip"),
                    old.get("contact"),
                    old.get("labels") or {},
                    old.get("heartbeat_interval_s", self._settings.heartbeat_default_interval_s),
                )
                await conn.execute(
                    """
                    UPDATE device SET replaced_by=$3, replaced_at=now(), updated_at=now()
                    WHERE tenant_id=$1 AND device_id=$2
                    """,
                    tenant_id,
                    device_id,
                    new_device_id,
                )
            assert row is not None
            await self._lifecycle.retire(tenant_id, device_id, reason=payload.get("reason") or "replaced", actor=actor)
        except AppError:
            raise
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.replace",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=True,
            before={"deviceId": str(device_id)},
            after={"replacedBy": str(new_device_id)},
        )
        new_device = await self.get_device(tenant_id, new_device_id)
        return {"old": old, "new": new_device}

    # ---------------------------------------------------------- import task
    async def import_devices(self, tenant_id: UUID, rows: list[dict[str, Any]], *, actor: str) -> dict[str, Any]:
        task_id = await self._repo.create_import_task(tenant_id)
        accepted = 0
        failures: list[dict[str, Any]] = []
        for index, raw in enumerate(rows):
            try:
                parsed = DeviceImportRow.model_validate(raw).model_dump(exclude_none=True)
                await self.create_device(tenant_id, parsed, actor=actor)
                accepted += 1
            except (AppError, ValueError) as exc:
                code = exc.code if isinstance(exc, AppError) else ErrorCode.INVALID_ARGUMENT.value
                message = exc.message if isinstance(exc, AppError) else str(exc)
                failures.append({"row": index, "code": code, "message": message})
        rejected = len(failures)
        status = "COMPLETED" if rejected == 0 else ("FAILED" if accepted == 0 else "COMPLETED")
        await self._repo.update_import_task(
            task_id,
            status=status,
            total=len(rows),
            accepted=accepted,
            rejected=rejected,
            failures=failures,
        )
        task = await self._repo.get_import_task(tenant_id, task_id)
        assert task is not None
        return task

    async def get_import_task(self, tenant_id: UUID, task_id: UUID) -> dict[str, Any]:
        task = await self._repo.get_import_task(tenant_id, task_id)
        if task is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "导入任务不存在", details={"taskId": str(task_id)})
        return task
