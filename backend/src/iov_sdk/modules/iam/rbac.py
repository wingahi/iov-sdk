"""RBAC：角色×资源×动作矩阵（对齐《02-需求文档》§3.3 的角色划分）。

业务服务不自行解析权限：统一通过本模块或本地策略缓存判定。
"""

from __future__ import annotations

from iov_sdk.kernel import Principal, Role
from iov_sdk.kernel.errors import AppError, ErrorCode

ALL_PERMISSIONS: frozenset[str] = frozenset(
    {
        "vendor:read",
        "vendor:write",
        "device_model:read",
        "device_model:write",
        "device:read",
        "device:write",
        "device:delete",
        "tag:write",
        "device_import:write",
        "device_export:read",
        "model:read",
        "model:write",
        "model:publish",
        "mapping:read",
        "mapping:write",
        "driver:read",
        "driver:write",
        "driver:upgrade",
        "command:read",
        "command:send",
        "command:cancel",
        "property:read",
        "property:write",
        "service:call",
        "event:read",
        "alarm:read",
        "alarm:write",
        "subscription:read",
        "subscription:write",
        "config:read",
        "config:write",
        "tenant:read",
        "tenant:write",
        "audit:read",
        "export:create",
        "export:read",
        "credential:write",
        "health:read",
    }
)

_READ_ONLY = frozenset(perm for perm in ALL_PERMISSIONS if perm.endswith(":read"))

ROLE_PERMISSIONS: dict[str, frozenset[str]] = {
    Role.PLATFORM_ADMIN: frozenset({"*"}),
    Role.TENANT_ADMIN: ALL_PERMISSIONS - {"tenant:write"},
    Role.PLATFORM_OPS: _READ_ONLY
    | {
        "device:write",
        "command:send",
        "command:cancel",
        "config:write",
        "driver:upgrade",
        "alarm:write",
        "export:create",
    },
    Role.VENDOR: frozenset(
        {
            "vendor:read",
            "device_model:read",
            "model:read",
            "model:write",
            "model:publish",
            "mapping:read",
            "mapping:write",
            "driver:read",
            "driver:write",
            "device:read",
            "event:read",
        }
    ),
    Role.BUSINESS_DEV: frozenset(
        {
            "vendor:read",
            "device_model:read",
            "device:read",
            "model:read",
            "mapping:read",
            "driver:read",
            "command:read",
            "command:send",
            "property:read",
            "property:write",
            "service:call",
            "event:read",
            "alarm:read",
            "alarm:write",
            "subscription:read",
            "subscription:write",
            "config:read",
            "export:create",
            "export:read",
        }
    ),
    Role.AUDITOR: frozenset(_READ_ONLY | {"audit:read", "export:create"}),
    Role.READONLY: frozenset(_READ_ONLY),
}


def permissions_for(roles: set[str] | frozenset[str]) -> frozenset[str]:
    granted: set[str] = set()
    for role in roles:
        granted |= ROLE_PERMISSIONS.get(role, frozenset())
    if "*" in granted:
        return ALL_PERMISSIONS
    return frozenset(granted)


class RBAC:
    @staticmethod
    def has_permission(roles: set[str] | frozenset[str], permission: str) -> bool:
        if permission not in ALL_PERMISSIONS:
            raise AppError(ErrorCode.FORBIDDEN, "未登记的权限点", details={"permission": permission})
        granted = permissions_for(roles)
        return permission in granted

    @staticmethod
    def require(principal: Principal, permission: str) -> None:
        if not RBAC.has_permission(principal.roles, permission):
            raise AppError(
                ErrorCode.FORBIDDEN,
                "权限不足",
                details={"permission": permission, "roles": sorted(principal.roles)},
            )


def require_permission(principal: Principal, permission: str) -> None:
    RBAC.require(principal, permission)
