"""API 依赖：鉴权、租户隔离、RBAC、配额与通用参数。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import Depends, Request

from iov_sdk.api.container import Container
from iov_sdk.kernel import Principal, Role, page_size
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.auth import credentials_from
from iov_sdk.modules.iam.rbac import RBAC


def get_container(request: Request) -> Container:
    container: Container | None = getattr(request.app.state, "container", None)
    if container is None:
        raise AppError(ErrorCode.SYS_DEPENDENCY_UNAVAILABLE, "服务尚未就绪", details={"dependency": "container"})
    return container


async def current_principal(request: Request) -> Principal:
    container = get_container(request)
    headers = {key.lower(): value for key, value in request.headers.items()}
    creds = credentials_from(headers, request.query_params)
    return await container.auth.authenticate(
        creds,
        method=request.method,
        path=request.url.path,
        body=await request.body(),
    )


async def tenant_scope(
    request: Request, principal: Principal = Depends(current_principal)
) -> UUID:
    requested = request.headers.get("x-tenant-id")
    if not requested:
        return UUID(principal.tenant_id)
    if Role.PLATFORM_ADMIN not in principal.roles:
        try:
            UUID(requested)
        except ValueError as exc:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "X-Tenant-Id 非法") from exc
        from iov_sdk.modules.tenant_service import TenantService

        TenantService.enforce_isolation(principal.tenant_id, requested)
    try:
        return UUID(requested)
    except ValueError as exc:
        raise AppError(ErrorCode.INVALID_ARGUMENT, "X-Tenant-Id 非法") from exc


def require_permission(permission: str) -> Any:
    async def dependency(principal: Principal = Depends(current_principal)) -> Principal:
        RBAC.require(principal, permission)
        return principal

    return dependency


def limit_param(limit: int | None) -> int:
    return page_size(limit)


def if_match_epoch(request: Request) -> int | None:
    value = request.headers.get("if-match")
    if not value:
        return None
    value = value.strip().strip('"')
    if value.startswith("W/"):
        value = value[2:].strip('"')
    try:
        return int(value)
    except ValueError as exc:
        raise AppError(
            ErrorCode.INVALID_ARGUMENT, "If-Match 必须为 epoch 整数", details={"ifMatch": value}
        ) from exc
