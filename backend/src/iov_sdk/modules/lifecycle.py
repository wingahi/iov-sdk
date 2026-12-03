"""lifecycle-service：设备状态机唯一写者（《05》§1.6）。

状态转移带 ``reason``、``actor``、``epoch``；``device.status`` 仅本服务写入，
其他模块只读投影。离线判定为设备级 3× 心跳周期，独立于 Cell 健康探测。
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import AuditRepository, DeviceRegistryRepository
from iov_sdk.kernel.errors import AppError, ErrorCode

# 完整转移表：当前状态 -> 允许到的下一状态集合
ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    "REGISTERED": frozenset({"ACTIVE", "MIGRATING", "RETIRED"}),
    "ACTIVE": frozenset({"DEGRADED", "OFFLINE", "MIGRATING", "RETIRED"}),
    "DEGRADED": frozenset({"ACTIVE", "OFFLINE", "MIGRATING", "RETIRED"}),
    "OFFLINE": frozenset({"ACTIVE", "MIGRATING", "RETIRED"}),
    "MIGRATING": frozenset({"ACTIVE", "DEGRADED", "OFFLINE"}),
    "RETIRED": frozenset(),
}

TERMINAL_STATE = "RETIRED"


@dataclass(frozen=True)
class Transition:
    device_id: UUID
    from_state: str
    to_state: str
    epoch: int | None
    reason: str | None
    actor: str


class LifecycleService:
    def __init__(
        self,
        registry_repo: DeviceRegistryRepository,
        audit: AuditRepository,
        *,
        heartbeat_interval_s: int = 60,
    ) -> None:
        self._repo = registry_repo
        self._audit = audit
        self._heartbeat_interval_s = heartbeat_interval_s

    def can_transition(self, current: str, target: str) -> bool:
        return target in ALLOWED_TRANSITIONS.get(current, frozenset())

    async def _transition(
        self,
        tenant_id: UUID,
        device_id: UUID,
        target: str,
        *,
        epoch: int | None,
        reason: str | None,
        actor: str,
    ) -> dict[str, Any]:
        device = await self._repo.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        current = device["status"]
        if current == TERMINAL_STATE:
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已退役，终态不可恢复",
                details={"deviceId": str(device_id), "state": current},
            )
        if not self.can_transition(current, target):
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                f"非法状态转移 {current} -> {target}",
                details={"deviceId": str(device_id), "from": current, "to": target},
            )
        if epoch is not None and int(device.get("epoch", 0)) > epoch:
            raise AppError(
                ErrorCode.CELL_STALE_EPOCH,
                "旧 epoch 写入被拒绝",
                details={"deviceId": str(device_id), "currentEpoch": int(device["epoch"]), "epoch": epoch},
            )
        updated = await self._repo.update_status(
            tenant_id, device_id, target, epoch=epoch, reason=reason
        )
        if updated is None:
            raise AppError(ErrorCode.DEV_INVALID_STATE, "状态更新未命中")
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="lifecycle.transition",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            before={"status": current},
            after={"status": target, "reason": reason, "epoch": epoch},
        )
        return updated

    async def activate(
        self, tenant_id: UUID, device_id: UUID, *, epoch: int | None = None, actor: str = "system"
    ) -> dict[str, Any]:
        device = await self._repo.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        target = "ACTIVE"
        if device["status"] == "ACTIVE":
            return device
        return await self._transition(
            tenant_id, device_id, target, epoch=epoch, reason="first_access", actor=actor
        )

    async def degrade(
        self, tenant_id: UUID, device_id: UUID, *, reason: str, epoch: int | None = None, actor: str = "system"
    ) -> dict[str, Any]:
        return await self._transition(
            tenant_id, device_id, "DEGRADED", epoch=epoch, reason=reason, actor=actor
        )

    async def recover(
        self, tenant_id: UUID, device_id: UUID, *, epoch: int | None = None, actor: str = "system"
    ) -> dict[str, Any]:
        return await self._transition(
            tenant_id, device_id, "ACTIVE", epoch=epoch, reason="recovered", actor=actor
        )

    async def heartbeat(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any]:
        device = await self._repo.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        if device["status"] == TERMINAL_STATE:
            raise AppError(ErrorCode.DEV_INVALID_STATE, "设备已退役")
        if device["status"] in ("REGISTERED", "OFFLINE"):
            return await self._transition(
                tenant_id, device_id, "ACTIVE", epoch=None, reason="heartbeat", actor="device"
            )
        updated = await self._repo.heartbeat(tenant_id, device_id)
        if updated is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        return updated

    async def mark_offline(
        self, tenant_id: UUID, device_id: UUID, *, reason: str = "heartbeat_timeout"
    ) -> dict[str, Any] | None:
        device = await self._repo.get_device(tenant_id, device_id)
        if device is None or device["status"] in ("OFFLINE", TERMINAL_STATE):
            return None
        if not self.can_transition(device["status"], "OFFLINE"):
            return None
        return await self._transition(
            tenant_id, device_id, "OFFLINE", epoch=None, reason=reason, actor="system"
        )

    async def begin_migration(
        self, tenant_id: UUID, device_id: UUID, *, epoch: int, actor: str = "system"
    ) -> dict[str, Any]:
        return await self._transition(
            tenant_id, device_id, "MIGRATING", epoch=epoch, reason="cell_migration", actor=actor
        )

    async def finish_migration(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        epoch: int,
        degraded: bool = False,
        reason: str | None = None,
    ) -> dict[str, Any]:
        target = "DEGRADED" if degraded else "ACTIVE"
        return await self._transition(
            tenant_id, device_id, target, epoch=epoch, reason=reason or "migration_complete", actor="system"
        )

    async def rollback_migration(
        self, tenant_id: UUID, device_id: UUID, *, epoch: int
    ) -> dict[str, Any]:
        return await self._transition(
            tenant_id, device_id, "OFFLINE", epoch=epoch, reason="migration_failed", actor="system"
        )

    async def retire(
        self, tenant_id: UUID, device_id: UUID, *, reason: str | None = None, actor: str = "operator"
    ) -> dict[str, Any]:
        return await self._transition(
            tenant_id, device_id, "RETIRED", epoch=None, reason=reason or "retired", actor=actor
        )

    async def record_firmware(
        self, tenant_id: UUID, device_id: UUID, firmware_version: str
    ) -> dict[str, Any]:
        updated = await self._repo.update_device(
            tenant_id, device_id, {"firmware_version": firmware_version}
        )
        if updated is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        await self._audit.append(
            tenant_id,
            actor="system",
            action="lifecycle.firmware_registered",
            target=f"device/{device_id}",
            result="SUCCESS",
            security_critical=False,
            after={"firmwareVersion": firmware_version},
        )
        return updated

    async def health(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any]:
        device = await self._repo.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        return {
            "deviceId": str(device_id),
            "status": device["status"],
            "lastHeartbeatAt": device.get("last_heartbeat_at"),
            "heartbeatIntervalS": device.get("heartbeat_interval_s", self._heartbeat_interval_s),
            "lastError": device.get("last_error"),
            "cellId": device.get("cell_id"),
            "epoch": device.get("epoch", 0),
        }

    async def scan_offline(self, limit: int = 100) -> int:
        """扫描心跳超时设备并置 OFFLINE；返回处理数量。"""
        expired = await self._repo.expired_heartbeats(limit)
        count = 0
        for item in expired:
            try:
                await self.mark_offline(item["tenant_id"], item["device_id"])
                count += 1
            except AppError:
                continue
        return count
