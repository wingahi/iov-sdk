"""driver-service：注册、版本、灰度升级、回滚与健康登记（《05》§1.2）。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import AuditRepository, DriverRepository
from iov_sdk.kernel import compare_semver
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.driver.manifest import (
    load_manifest,
    verify_manifest_signature,
    verify_platform_compatibility,
)
from iov_sdk.modules.sandbox.policy import validate_sandbox_policy
from iov_sdk.settings import Settings


class DriverService:
    def __init__(self, repo: DriverRepository, audit: AuditRepository, settings: Settings) -> None:
        self._repo = repo
        self._audit = audit
        self._settings = settings

    async def register(
        self, raw: str | dict[str, Any], *, tenant_id: UUID, actor: str
    ) -> dict[str, Any]:
        manifest = load_manifest(raw)
        verify_manifest_signature(manifest, self._settings.driver_signing_key)
        verify_platform_compatibility(manifest, self._settings.platform_version)
        validate_sandbox_policy(manifest)
        driver = await self._repo.get_by_key(manifest.driver_id)
        created = False
        if driver is None:
            driver = await self._repo.create_driver(
                {
                    "driver_key": manifest.driver_id,
                    "protocol": manifest.protocol,
                    "compatibility": manifest.compatibility.model_dump(by_alias=True),
                    "signature": manifest.signature.model_dump(by_alias=True),
                }
            )
            created = True
        existing_version = await self._repo.get_version(driver["driver_id"], manifest.version)
        if existing_version is not None:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动版本不可变，已存在",
                details={"driverKey": manifest.driver_id, "version": manifest.version},
            )
        await self._repo.add_version(driver["driver_id"], manifest.model_dump(by_alias=True))
        if not driver.get("current_version"):
            await self._repo.set_current_version(driver["driver_id"], manifest.version)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.register",
            target=f"driver/{manifest.driver_id}@{manifest.version}",
            result="SUCCESS",
            security_critical=True,
            after={"protocol": manifest.protocol, "created": created},
        )
        return await self.get(driver["driver_id"])

    async def get(self, driver_id: UUID) -> dict[str, Any]:
        driver = await self._repo.get(driver_id)
        if driver is None:
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "驱动不存在", details={"driverId": str(driver_id)})
        versions = await self._repo.list_versions(driver_id)
        return {**driver, "versions": versions}

    async def list_drivers(
        self, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        rows, next_cursor = await self._repo.list_drivers(cursor, limit)
        for row in rows:
            row["versions"] = await self._repo.list_versions(row["driver_id"])
        return rows, next_cursor

    async def upgrade(
        self, tenant_id: UUID, driver_id: UUID, version: str, percent: int, *, actor: str
    ) -> dict[str, Any]:
        driver = await self._repo.get(driver_id)
        if driver is None:
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "驱动不存在", details={"driverId": str(driver_id)})
        target = await self._repo.get_version(driver_id, version)
        if target is None:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "目标驱动版本不存在",
                details={"driverId": str(driver_id), "version": version},
            )
        if driver.get("current_version") and compare_semver(version, driver["current_version"]) < 0:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "升级目标版本低于当前版本，请使用回滚",
                details={"current": driver["current_version"], "target": version},
            )
        updated = await self._repo.set_current_version(driver_id, version)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.upgrade",
            target=f"driver/{driver_id}",
            result="SUCCESS",
            security_critical=True,
            before={"version": driver.get("current_version")},
            after={"version": version, "percent": percent},
        )
        assert updated is not None
        return {**updated, "rolloutPercent": percent}

    async def rollback(self, tenant_id: UUID, driver_id: UUID, *, actor: str) -> dict[str, Any]:
        driver = await self._repo.get(driver_id)
        if driver is None:
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "驱动不存在", details={"driverId": str(driver_id)})
        versions = await self._repo.list_versions(driver_id)
        current = driver.get("current_version")
        candidates = [
            item["version"]
            for item in versions
            if item["version"] != current
        ]
        if not candidates:
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "无可回滚版本")
        target = candidates[0]
        updated = await self._repo.set_current_version(driver_id, target)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.rollback",
            target=f"driver/{driver_id}",
            result="SUCCESS",
            security_critical=True,
            before={"version": current},
            after={"version": target},
        )
        assert updated is not None
        return updated
