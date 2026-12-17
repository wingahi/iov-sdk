"""tenant-service：租户、配额、隔离与项目模板（《05》§1.17）。

跨租户访问显式拒绝并返回 ``TENANT_MISMATCH``；配额超限返回
``TENANT_QUOTA_EXCEEDED``（附 ``Retry-After``）。计费本期不做。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.contracts.governance import TenantQuotas
from iov_sdk.infra.repo import AuditRepository, TenantRepository
from iov_sdk.kernel.errors import AppError, ErrorCode


class TenantService:
    def __init__(self, repo: TenantRepository, audit: AuditRepository) -> None:
        self._repo = repo
        self._audit = audit

    async def create(self, payload: dict[str, Any], *, actor: str) -> dict[str, Any]:
        quotas = TenantQuotas.model_validate(payload.get("quotas") or {}).model_dump(by_alias=True)
        row = await self._repo.create({**payload, "quotas": quotas})
        await self._audit.append(
            row["tenant_id"],
            actor=actor,
            action="tenant.create",
            target=f"tenant/{row['tenant_id']}",
            result="SUCCESS",
            security_critical=True,
            after={"name": row["name"], "quotas": quotas},
        )
        return row

    async def list_tenants(self) -> list[dict[str, Any]]:
        return await self._repo.list()

    async def get(self, tenant_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id)
        if row is None:
            raise AppError(ErrorCode.TENANT_MISMATCH, "租户不存在")
        return row

    async def update(
        self,
        tenant_id: UUID,
        *,
        name: str | None,
        status: str | None,
        quotas: dict[str, Any] | None,
        actor: str,
    ) -> dict[str, Any]:
        row = await self._repo.update(tenant_id, name=name, status=status, quotas=quotas)
        if row is None:
            raise AppError(ErrorCode.TENANT_MISMATCH, "租户不存在")
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="tenant.update",
            target=f"tenant/{tenant_id}",
            result="SUCCESS",
            security_critical=True,
            after={"name": name, "status": status, "quotas": quotas},
        )
        return row

    async def delete(self, tenant_id: UUID, *, actor: str) -> None:
        row = await self._repo.get(tenant_id)
        if row is None:
            raise AppError(ErrorCode.TENANT_NOT_FOUND, "租户不存在", details={"tenantId": str(tenant_id)})
        used = await self._repo.count_devices(tenant_id)
        if used:
            raise AppError(
                ErrorCode.TENANT_IN_USE,
                "租户下仍有设备，需先删除设备",
                details={"tenantId": str(tenant_id), "devices": used},
            )
        await self._repo.delete(tenant_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="tenant.delete",
            target=f"tenant/{tenant_id}",
            result="SUCCESS",
            security_critical=True,
            before={"name": row["name"], "status": row["status"]},
        )

    async def assert_active(self, tenant_id: UUID) -> dict[str, Any]:
        tenant = await self.get(tenant_id)
        if tenant["status"] != "ACTIVE":
            raise AppError(ErrorCode.FORBIDDEN, "租户已停用", details={"tenantId": str(tenant_id)})
        return tenant

    async def check_device_quota(self, tenant_id: UUID) -> None:
        tenant = await self.assert_active(tenant_id)
        quotas = TenantQuotas.model_validate(tenant.get("quotas") or {})
        used = await self._repo.count_devices(tenant_id)
        if used >= quotas.devices:
            raise AppError(
                ErrorCode.TENANT_QUOTA_EXCEEDED,
                "设备配额已用尽",
                details={"quota": quotas.devices, "used": used},
                headers={"Retry-After": "60"},
            )

    @staticmethod
    def enforce_isolation(principal_tenant: str, requested_tenant: str | None) -> str:
        if requested_tenant and requested_tenant != principal_tenant:
            raise AppError(
                ErrorCode.TENANT_MISMATCH,
                "跨租户访问被拒绝",
                details={"requestedTenant": requested_tenant},
            )
        return principal_tenant
