"""北向 AK/SK 凭证生命周期 API：签发、查询、启停、轮换与吊销（§1.18）。"""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Body, Depends, Path, Query

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import (
    credential_issue_out,
    credential_out,
    credential_rotate_out,
)
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.credentials import (
    CredentialCreate,
    CredentialIssueOut,
    CredentialOut,
    CredentialRotateOut,
    CredentialRotateRequest,
)
from iov_sdk.kernel import ALL_ROLES, Principal, Role
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.rbac import permissions_for

router = APIRouter(prefix="/v1", tags=["credentials"])


def _assert_grantable(principal: Principal, roles: list[str]) -> None:
    """禁止签发超出调用者自身权限的凭证。"""
    unknown = sorted(set(roles) - ALL_ROLES)
    if unknown:
        raise AppError(
            ErrorCode.INVALID_ARGUMENT,
            "roles 包含未登记角色",
            details={"roles": unknown, "allowed": sorted(ALL_ROLES)},
        )
    if Role.PLATFORM_ADMIN in principal.roles:
        return
    requested = permissions_for(set(roles))
    granted = permissions_for(principal.roles)
    exceeded = sorted(requested - granted)
    if exceeded:
        raise AppError(
            ErrorCode.FORBIDDEN,
            "不能签发超出自身权限的凭证",
            details={"permissions": exceeded},
        )


@router.post("/credentials", response_model=CredentialIssueOut, status_code=201)
async def create_credential(
    payload: CredentialCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("credential:write")),
    container: Container = Depends(get_container),
) -> CredentialIssueOut:
    _assert_grantable(principal, payload.roles)
    issued = await container.credentials.issue(
        tenant_id,
        actor=payload.actor or principal.subject,
        roles=payload.roles,
        scopes=payload.scopes,
        description=payload.description,
        expires_in_days=payload.expires_in_days,
        operator=principal.subject,
    )
    return credential_issue_out(issued["credential"], issued["secretKey"])


@router.get("/credentials", response_model=Page[CredentialOut])
async def list_credentials(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("credential:read")),
    container: Container = Depends(get_container),
) -> Page[CredentialOut]:
    rows, next_cursor = await container.credentials.list_credentials(
        tenant_id, cursor, limit_param(limit)
    )
    return Page[CredentialOut](
        items=[credential_out(row) for row in rows], next_cursor=next_cursor
    )


@router.get("/credentials/{access_key}", response_model=CredentialOut)
async def get_credential(
    access_key: str = Path(min_length=1, max_length=64),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("credential:read")),
    container: Container = Depends(get_container),
) -> CredentialOut:
    row = await container.credentials.get_credential(tenant_id, access_key)
    return credential_out(row)


@router.post("/credentials/{access_key}/disable", response_model=CredentialOut)
async def disable_credential(
    access_key: str = Path(min_length=1, max_length=64),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("credential:write")),
    container: Container = Depends(get_container),
) -> CredentialOut:
    row = await container.credentials.set_enabled(
        tenant_id, access_key, enabled=False, actor=principal.subject
    )
    return credential_out(row)


@router.post("/credentials/{access_key}/enable", response_model=CredentialOut)
async def enable_credential(
    access_key: str = Path(min_length=1, max_length=64),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("credential:write")),
    container: Container = Depends(get_container),
) -> CredentialOut:
    row = await container.credentials.set_enabled(
        tenant_id, access_key, enabled=True, actor=principal.subject
    )
    return credential_out(row)


@router.post(
    "/credentials/{access_key}/rotate",
    response_model=CredentialRotateOut,
    status_code=201,
)
async def rotate_credential(
    access_key: str = Path(min_length=1, max_length=64),
    payload: CredentialRotateRequest = Body(default=CredentialRotateRequest()),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("credential:write")),
    container: Container = Depends(get_container),
) -> CredentialRotateOut:
    issued, previous = await container.credentials.rotate(
        tenant_id,
        access_key,
        actor=principal.subject,
        description=payload.description,
        expires_in_days=payload.expires_in_days,
    )
    return credential_rotate_out(
        issued["credential"], previous, issued["secretKey"]
    )


@router.post("/credentials/{access_key}/revoke", response_model=CredentialOut)
async def revoke_credential(
    access_key: str = Path(min_length=1, max_length=64),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("credential:write")),
    container: Container = Depends(get_container),
) -> CredentialOut:
    row = await container.credentials.revoke(
        tenant_id, access_key, actor=principal.subject
    )
    return credential_out(row)
