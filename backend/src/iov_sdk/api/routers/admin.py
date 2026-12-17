"""管理 API：租户、审计、导出任务（§4.3）。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import audit_out, tenant_out, to_model
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.governance import (
    AuditOut,
    ExportCreate,
    ExportTaskOut,
    TenantCreate,
    TenantOut,
)
from iov_sdk.kernel import Principal, Role

router = APIRouter(prefix="/v1", tags=["admin"])


@router.post("/tenants", response_model=TenantOut, status_code=201)
async def create_tenant(
    payload: TenantCreate,
    principal: Principal = Depends(require_permission("tenant:write")),
    container: Container = Depends(get_container),
) -> TenantOut:
    row = await container.tenants.create(payload.model_dump(), actor=principal.subject)
    return tenant_out(row)


@router.get("/tenants", response_model=Page[TenantOut])
async def list_tenants(
    principal: Principal = Depends(require_permission("tenant:read")),
    container: Container = Depends(get_container),
) -> Page[TenantOut]:
    if Role.PLATFORM_ADMIN in principal.roles or Role.PLATFORM_OPS in principal.roles:
        rows = await container.tenants.list_tenants()
    else:
        rows = [await container.tenants.get(UUID(principal.tenant_id))]
    return Page[TenantOut](items=[tenant_out(row) for row in rows], next_cursor=None)


@router.get("/tenants/{tenant_id}", response_model=TenantOut)
async def get_tenant(
    tenant_id: UUID,
    principal: Principal = Depends(require_permission("tenant:read")),
    container: Container = Depends(get_container),
) -> TenantOut:
    if Role.PLATFORM_ADMIN not in principal.roles and str(tenant_id) != principal.tenant_id:
        from iov_sdk.kernel.errors import AppError, ErrorCode

        raise AppError(ErrorCode.TENANT_MISMATCH, "跨租户访问被拒绝")
    row = await container.tenants.get(tenant_id)
    return tenant_out(row)


@router.delete("/tenants/{tenant_id}", status_code=204)
async def delete_tenant(
    tenant_id: UUID,
    principal: Principal = Depends(require_permission("tenant:delete")),
    container: Container = Depends(get_container),
) -> Response:
    await container.tenants.delete(tenant_id, actor=principal.subject)
    return Response(status_code=204)


@router.get("/audit-logs", response_model=Page[AuditOut])
async def query_audit_logs(
    from_time: datetime | None = Query(default=None, alias="from"),
    to_time: datetime | None = Query(default=None, alias="to"),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("audit:read")),
    container: Container = Depends(get_container),
) -> Page[AuditOut]:
    now = datetime.now(UTC)
    rows = await container.audit_repo.query(
        tenant_id,
        from_time=from_time or now - timedelta(days=7),
        to_time=to_time or now,
        cursor=cursor,
        limit=limit_param(limit),
    )
    items = [audit_out(row) for row in rows]
    next_cursor = None
    if items:
        last = rows[-1]
        from iov_sdk.kernel import cursor_time, encode_cursor

        next_cursor = encode_cursor({"ts": cursor_time(last["ts"]), "id": str(last["audit_id"])})
    return Page[AuditOut](items=items, next_cursor=next_cursor)


@router.post("/exports", response_model=ExportTaskOut, status_code=201)
async def create_export(
    payload: ExportCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("export:create")),
    container: Container = Depends(get_container),
) -> ExportTaskOut:
    task = await container.exports.create(
        tenant_id,
        payload.model_dump(),
        roles=sorted(principal.roles),
        actor=principal.subject,
    )
    return to_model(ExportTaskOut, task)


@router.get("/exports", response_model=Page[ExportTaskOut])
async def list_exports(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("export:read")),
    container: Container = Depends(get_container),
) -> Page[ExportTaskOut]:
    rows, next_cursor = await container.exports.list_for_tenant(tenant_id, cursor, limit_param(limit))
    return Page[ExportTaskOut](items=[to_model(ExportTaskOut, row) for row in rows], next_cursor=next_cursor)


@router.get("/exports/{task_id}", response_model=ExportTaskOut)
async def get_export(
    task_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("export:read")),
    container: Container = Depends(get_container),
) -> ExportTaskOut:
    return to_model(ExportTaskOut, await container.exports.get(tenant_id, task_id))


@router.post("/exports/{task_id}/cancel", response_model=ExportTaskOut)
async def cancel_export(
    task_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("export:delete")),
    container: Container = Depends(get_container),
) -> ExportTaskOut:
    task = await container.exports.cancel(tenant_id, task_id, actor=principal.subject)
    return to_model(ExportTaskOut, task)


@router.delete("/exports/{task_id}", status_code=204)
async def delete_export(
    task_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("export:delete")),
    container: Container = Depends(get_container),
) -> Response:
    await container.exports.delete(tenant_id, task_id, actor=principal.subject)
    return Response(status_code=204)
