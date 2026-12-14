"""config-service：版本、灰度、回滚与漂移检测（《05》§1.13）。

版本 semver + 单调 revision，不可变且签名；灰度按租户/Cell/站点/百分比；
回滚以新增 revision 记录 last-known-good，不覆盖历史。
"""

from __future__ import annotations

import hashlib
import hmac
import json
from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import (
    AuditRepository,
    ConfigDeliveryRepository,
    ConfigVersionRepository,
)
from iov_sdk.kernel import parse_semver, stable_ratio
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings


class ConfigService:
    def __init__(
        self,
        repo: ConfigVersionRepository,
        delivery_repo: ConfigDeliveryRepository,
        audit: AuditRepository,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._delivery_repo = delivery_repo
        self._audit = audit
        self._settings = settings

    def _sign(self, version: str, scope: dict[str, Any], payload: dict[str, Any]) -> str:
        raw = json.dumps(
            {"version": version, "scope": scope, "payload": payload},
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            default=str,
        ).encode("utf-8")
        key = self._settings.config_signing_key.encode("utf-8")
        return hmac.new(key, raw, hashlib.sha256).hexdigest()

    async def publish(
        self, tenant_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        parse_semver(payload["version"])
        scope = payload["scope"]
        percent = int(scope.get("percent", 100))
        status = "ACTIVE" if percent >= 100 else "CANARY"
        signature = self._sign(payload["version"], scope, payload["payload"])
        row = await self._repo.publish(
            tenant_id,
            version=payload["version"],
            scope=scope,
            payload=payload["payload"],
            signature=signature,
            status=status,
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="config.publish",
            target=f"config/{row['version_id']}",
            result="SUCCESS",
            security_critical=True,
            after={"version": payload["version"], "revision": row["revision"], "status": status},
        )
        return row

    async def list_versions(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_versions(tenant_id, cursor, limit)

    async def get(self, tenant_id: UUID, version_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, version_id)
        if row is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "配置版本不存在", details={"versionId": str(version_id)})
        return row

    async def rollback(
        self, tenant_id: UUID, version_id: UUID, *, actor: str
    ) -> dict[str, Any]:
        current = await self.get(tenant_id, version_id)
        previous = await self._repo.previous_active(tenant_id, current["version"], current["revision"])
        if previous is None:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "没有可回滚的 last-known-good 版本",
                details={"versionId": str(version_id)},
            )
        await self._repo.mark_rolled_back(tenant_id, version_id)
        restored = await self._repo.publish(
            tenant_id,
            version=previous["version"],
            scope=previous["scope"],
            payload=previous["payload"],
            signature=self._sign(previous["version"], previous["scope"], previous["payload"]),
            status="ACTIVE",
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="config.rollback",
            target=f"config/{restored['version_id']}",
            result="SUCCESS",
            security_critical=True,
            before={"versionId": str(version_id), "revision": current["revision"]},
            after={"versionId": str(restored["version_id"]), "revision": restored["revision"]},
        )
        return restored

    async def desired_for(
        self,
        tenant_id: UUID,
        *,
        cell_id: str | None,
        site_id: UUID | None,
        device_id: UUID | str,
    ) -> dict[str, Any] | None:
        latest = await self._repo.latest(tenant_id)
        if latest is None:
            return None
        scope = latest["scope"]
        scope_cell = _scope_value(scope, "cellId", "cell_id")
        scope_site = _scope_value(scope, "siteId", "site_id")
        if scope_cell and cell_id and scope_cell != cell_id:
            return None
        if scope_site and site_id and str(scope_site) != str(site_id):
            return None
        percent = int(scope.get("percent", 100))
        if percent < 100 and stable_ratio(str(device_id)) * 100 >= percent:
            return None
        return latest

    async def deliver(
        self,
        tenant_id: UUID,
        *,
        target_type: str,
        target_id: str,
        cell_id: str | None,
        site_id: UUID | None,
        device_id: UUID | str,
    ) -> dict[str, Any] | None:
        """按目标范围选择期望配置，并记录一次下发（拉取式）。"""
        desired = await self.desired_for(
            tenant_id, cell_id=cell_id, site_id=site_id, device_id=device_id
        )
        if desired is None:
            return None
        delivery = await self._delivery_repo.record(
            tenant_id,
            target_type=target_type,
            target_id=target_id,
            version_id=desired["version_id"],
            version=desired["version"],
            revision=int(desired["revision"]),
        )
        return {"config": desired, "delivery": delivery}

    @staticmethod
    def detect_drift(desired: Any, actual: Any, prefix: str = "") -> list[dict[str, Any]]:
        """对比边缘/Cell 实际配置与期望配置，返回差异列表。"""
        drift: list[dict[str, Any]] = []
        if isinstance(desired, dict) and isinstance(actual, dict):
            for key in sorted(set(desired) | set(actual)):
                path = f"{prefix}.{key}" if prefix else key
                if key not in actual:
                    drift.append({"path": path, "expected": desired[key], "actual": None})
                elif key not in desired:
                    drift.append({"path": path, "expected": None, "actual": actual[key]})
                else:
                    drift.extend(ConfigService.detect_drift(desired[key], actual[key], path))
            return drift
        if desired != actual:
            drift.append({"path": prefix, "expected": desired, "actual": actual})
        return drift


def _scope_value(scope: dict[str, Any], camel: str, snake: str) -> Any:
    """兼容 config_version.scope 的两种键风格（发布入库为 snake，外部可能为 camel）。"""
    if camel in scope:
        return scope.get(camel)
    return scope.get(snake)

