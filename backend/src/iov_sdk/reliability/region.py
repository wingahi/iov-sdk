"""区域控制面自治状态机与冲突解决（《05》§5.6 R-06）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


class RegionState(StrEnum):
    CONNECTED = "CONNECTED"
    PARTITIONED = "PARTITIONED"
    AUTONOMOUS = "AUTONOMOUS"
    RECONCILING = "RECONCILING"


_ALLOWED: dict[RegionState, set[RegionState]] = {
    RegionState.CONNECTED: {RegionState.PARTITIONED},
    RegionState.PARTITIONED: {RegionState.AUTONOMOUS, RegionState.CONNECTED},
    RegionState.AUTONOMOUS: {RegionState.RECONCILING},
    RegionState.RECONCILING: {RegionState.CONNECTED, RegionState.RECONCILING},
}


@dataclass
class ReconcileReport:
    tenants_applied: int = 0
    devices_merged: int = 0
    conflicts: list[dict[str, Any]] = field(default_factory=list)
    batches: int = 0


class RegionAutonomy:
    def __init__(self, *, autonomy_on_partition: bool = True, batch_size: int = 10_000) -> None:
        self.state = RegionState.CONNECTED
        self._autonomy_on_partition = autonomy_on_partition
        self._batch_size = batch_size

    def _transition(self, target: RegionState) -> RegionState:
        if target not in _ALLOWED[self.state]:
            raise ValueError(f"非法区域状态转移 {self.state.value} -> {target.value}")
        self.state = target
        return target

    def on_partition(self) -> RegionState:
        self._transition(RegionState.PARTITIONED)
        if self._autonomy_on_partition:
            self._transition(RegionState.AUTONOMOUS)
        return self.state

    def on_restore(self) -> RegionState:
        if self.state is RegionState.CONNECTED:
            return self.state
        if self.state is RegionState.PARTITIONED:
            return self._transition(RegionState.CONNECTED)
        self._transition(RegionState.RECONCILING)
        return self.state

    def connected(self) -> RegionState:
        if self.state is RegionState.RECONCILING:
            return self._transition(RegionState.CONNECTED)
        return self.state

    def reconcile(
        self,
        tenants: list[dict[str, Any]],
        devices: list[tuple[dict[str, Any], dict[str, Any]]],
    ) -> ReconcileReport:
        """租户以全局版本优先；设备归属 epoch 大者胜；同 epoch 冲突进人工对账。"""
        report = ReconcileReport()
        for tenant in tenants:
            if tenant.get("apply", True):
                report.tenants_applied += 1
            if report.tenants_applied % self._batch_size == 0:
                report.batches += 1
        for local, remote in devices:
            decision = self.resolve_device(local, remote)
            if decision == "conflict":
                report.conflicts.append(
                    {"local": local.get("deviceId"), "remote": remote.get("deviceId"), "reason": "same_epoch"}
                )
                continue
            if decision in ("local", "remote"):
                report.devices_merged += 1
        return report

    @staticmethod
    def resolve_device(local: dict[str, Any], remote: dict[str, Any]) -> str:
        local_epoch = int(local.get("epoch", -1))
        remote_epoch = int(remote.get("epoch", -1))
        if local_epoch > remote_epoch:
            return "local"
        if remote_epoch > local_epoch:
            return "remote"
        if local.get("cellId") == remote.get("cellId"):
            return "local"
        return "conflict"

    @staticmethod
    def resolve_tenant(local_version: int, global_version: int) -> str:
        return "global" if global_version >= local_version else "local"
