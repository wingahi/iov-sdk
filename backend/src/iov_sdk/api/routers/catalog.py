"""目录 API：厂商、设备型号、设备、标签、版本、替换与批量导入（§4.3）。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.responses import JSONResponse

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    if_match_epoch,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import dump, import_task_out, lifecycle_out, to_model
from iov_sdk.contracts.catalog import (
    DeviceCreate,
    DeviceLifecycleOut,
    DeviceListOut,
    DeviceModelCreate,
    DeviceModelOut,
    DeviceOut,
    DeviceReplaceRequest,
    DeviceUpdate,
    DeviceVersionsOut,
    ImportTaskOut,
    TagCreate,
    TagUpdate,
    VendorCreate,
    VendorOut,
)
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.governance import ExportTaskOut, ImportTaskCreate
from iov_sdk.kernel import Principal

router = APIRouter(prefix="/v1", tags=["catalog"])


@router.post("/vendors", response_model=VendorOut, status_code=201)
async def create_vendor(
    payload: VendorCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("vendor:write")),
    container: Container = Depends(get_container),
) -> VendorOut:
    row = await container.registry.create_vendor(tenant_id, payload.model_dump(), actor=principal.subject)
    return to_model(VendorOut, row)


@router.get("/vendors", response_model=Page[VendorOut])
async def list_vendors(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("vendor:read")),
    container: Container = Depends(get_container),
) -> Page[VendorOut]:
    rows, next_cursor = await container.registry.list_vendors(tenant_id, cursor, limit_param(limit))
    return Page[VendorOut](items=[to_model(VendorOut, row) for row in rows], next_cursor=next_cursor)


@router.delete("/vendors/{vendor_id}", status_code=204)
async def delete_vendor(
    vendor_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("vendor:delete")),
    container: Container = Depends(get_container),
) -> Response:
    await container.registry.delete_vendor(tenant_id, vendor_id, actor=principal.subject)
    return Response(status_code=204)


@router.post("/device-models", response_model=DeviceModelOut, status_code=201)
async def create_device_model(
    payload: DeviceModelCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_model:write")),
    container: Container = Depends(get_container),
) -> DeviceModelOut:
    row = await container.registry.create_device_model(tenant_id, payload.model_dump(), actor=principal.subject)
    return to_model(DeviceModelOut, row)


@router.get("/device-models", response_model=Page[DeviceModelOut])
async def list_device_models(
    vendor_id: UUID | None = Query(default=None, alias="vendorId"),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device_model:read")),
    container: Container = Depends(get_container),
) -> Page[DeviceModelOut]:
    rows, next_cursor = await container.registry.list_device_models(tenant_id, vendor_id, cursor, limit_param(limit))
    return Page[DeviceModelOut](items=[to_model(DeviceModelOut, row) for row in rows], next_cursor=next_cursor)


@router.delete("/device-models/{model_id}", status_code=204)
async def delete_device_model(
    model_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_model:delete")),
    container: Container = Depends(get_container),
) -> Response:
    await container.registry.delete_device_model(tenant_id, model_id, actor=principal.subject)
    return Response(status_code=204)


@router.get("/devices/export", response_model=ExportTaskOut)
async def export_devices(
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_export:read")),
    container: Container = Depends(get_container),
) -> ExportTaskOut:
    now = datetime.now(UTC)
    task = await container.exports.create(
        tenant_id,
        {
            "data_type": "devices",
            "format": "json",
            "from_time": now - timedelta(days=1),
            "to_time": now,
            "device_ids": [],
        },
        roles=sorted(principal.roles),
        actor=principal.subject,
    )
    return to_model(ExportTaskOut, task)


@router.post("/devices", response_model=DeviceOut)
async def create_device(
    payload: DeviceCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device:write")),
    container: Container = Depends(get_container),
) -> Any:
    row, created = await container.registry.create_device(tenant_id, payload.model_dump(), actor=principal.subject)
    return JSONResponse(status_code=201 if created else 200, content=dump(to_model(DeviceOut, row)))


@router.get("/devices", response_model=DeviceListOut)
async def list_devices(
    status: str | None = Query(default=None),
    site_id: UUID | None = Query(default=None, alias="siteId"),
    cell_id: str | None = Query(default=None, alias="cellId"),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device:read")),
    container: Container = Depends(get_container),
) -> DeviceListOut:
    rows, next_cursor = await container.registry.list_devices(
        tenant_id,
        status=status,
        site_id=site_id,
        cell_id=cell_id,
        cursor=cursor,
        limit=limit_param(limit),
    )
    return DeviceListOut(items=[to_model(DeviceOut, row) for row in rows], next_cursor=next_cursor)


@router.post("/devices/import", response_model=ImportTaskOut)
async def import_devices(
    payload: ImportTaskCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_import:write")),
    container: Container = Depends(get_container),
) -> ImportTaskOut:
    task = await container.registry.import_devices(tenant_id, payload.rows, actor=principal.subject)
    return import_task_out(task)


@router.get("/devices/{device_id}", response_model=DeviceOut)
async def get_device(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device:read")),
    container: Container = Depends(get_container),
) -> DeviceOut:
    row = await container.registry.get_device(tenant_id, device_id)
    return to_model(DeviceOut, row)


@router.patch("/devices/{device_id}", response_model=DeviceOut)
async def update_device(
    device_id: UUID,
    payload: DeviceUpdate,
    request: Request,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device:write")),
    container: Container = Depends(get_container),
) -> DeviceOut:
    fields = payload.model_dump(exclude_unset=True, exclude_none=True)
    row = await container.registry.update_device(
        tenant_id,
        device_id,
        fields,
        expected_epoch=if_match_epoch(request),
        actor=principal.subject,
    )
    return to_model(DeviceOut, row)


@router.delete("/devices/{device_id}", response_model=DeviceOut)
async def delete_device(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device:delete")),
    container: Container = Depends(get_container),
) -> DeviceOut:
    row = await container.registry.delete_device(tenant_id, device_id, actor=principal.subject)
    return to_model(DeviceOut, row)


@router.post("/devices/{device_id}/activate", response_model=DeviceLifecycleOut)
async def activate_device(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device:activate")),
    container: Container = Depends(get_container),
) -> DeviceLifecycleOut:
    row = await container.lifecycle.activate(tenant_id, device_id, actor=principal.subject)
    return lifecycle_out(row)


@router.post("/devices/{device_id}/heartbeat", response_model=DeviceLifecycleOut)
async def device_heartbeat(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device:heartbeat")),
    container: Container = Depends(get_container),
) -> DeviceLifecycleOut:
    row = await container.lifecycle.heartbeat(tenant_id, device_id)
    return lifecycle_out(row)


@router.post("/devices/{device_id}/tags")
async def add_tag(
    device_id: UUID,
    payload: TagCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("tag:write")),
    container: Container = Depends(get_container),
) -> list[dict[str, str]]:
    return await container.registry.add_tag(tenant_id, device_id, payload.key, payload.value, actor=principal.subject)


@router.put("/devices/{device_id}/tags/{key}")
async def update_tag(
    device_id: UUID,
    key: str,
    payload: TagUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("tag:write")),
    container: Container = Depends(get_container),
) -> list[dict[str, str]]:
    return await container.registry.update_tag(tenant_id, device_id, key, payload.value, actor=principal.subject)


@router.delete("/devices/{device_id}/tags/{key}")
async def delete_tag(
    device_id: UUID,
    key: str,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("tag:write")),
    container: Container = Depends(get_container),
) -> list[dict[str, str]]:
    return await container.registry.delete_tag(tenant_id, device_id, key, actor=principal.subject)


@router.get("/devices/{device_id}/tags")
async def list_tags(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device:read")),
    container: Container = Depends(get_container),
) -> list[dict[str, str]]:
    return await container.registry.list_tags(tenant_id, device_id)


@router.get("/devices/{device_id}/versions", response_model=DeviceVersionsOut)
async def device_versions(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device:read")),
    container: Container = Depends(get_container),
) -> DeviceVersionsOut:
    row = await container.registry.versions(tenant_id, device_id)
    return to_model(DeviceVersionsOut, row)


@router.post("/devices/{device_id}/replace")
async def replace_device(
    device_id: UUID,
    payload: DeviceReplaceRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device:write")),
    container: Container = Depends(get_container),
) -> dict[str, Any]:
    result = await container.registry.replace_device(
        tenant_id, device_id, payload.model_dump(), actor=principal.subject
    )
    return {
        "old": dump(to_model(DeviceOut, result["old"])),
        "new": dump(to_model(DeviceOut, result["new"])),
    }
