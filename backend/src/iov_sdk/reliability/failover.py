"""Cell 故障接管编排与归属租约 fencing（《05》§5.4 R-04）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Awaitable, Callable

from iov_sdk.kernel.errors import AppError, ErrorCode


class CellState(str, Enum):
    ACTIVE = "ACTIVE"
    SUSPECT = "SUSPECT"
    FAILED = "FAILED"
    FAILOVER = "FAILOVER"
    DRAINING = "DRAINING"
    RETIRED = "RETIRED"


_ALLOWED: dict[CellState, set[CellState]] = {
    CellState.ACTIVE: {CellState.SUSPECT, CellState.DRAINING},
    CellState.SUSPECT: {CellState.FAILED, CellState.ACTIVE},
    CellState.FAILED: {CellState.FAILOVER},
    CellState.FAILOVER: {CellState.DRAINING, CellState.ACTIVE},
    CellState.DRAINING: {CellState.RETIRED, CellState.ACTIVE},
    CellState.RETIRED: set(),
}


@dataclass
class FailoverBudget:
    detect_s: float = 30.0
    metadata_restore_s: float = 60.0
    route_switch_s: float = 30.0
    reconnect_s: float = 26 * 60.0
    verify_s: float = 120.0
    end_to_end_rto_s: float = 1800.0
    critical_tenant_rto_s: float = 900.0

    @property
    def total_s(self) -> float:
        return (
            self.detect_s
            + self.metadata_restore_s
            + self.route_switch_s
            + self.reconnect_s
            + self.verify_s
        )


@dataclass
class CapacitySnapshot:
    connections_capacity: int
    connections_used: int
    storage_free_ratio: float
    partition_free: int
    device_requirement: int


@dataclass
class FailoverResult:
    cell_id: str
    standby_cell: str
    phases: list[str] = field(default_factory=list)
    budget_s: float = 0.0
    success: bool = False
    rolled_back: bool = False

    def as_dict(self) -> dict[str, Any]:
        return {
            "cellId": self.cell_id,
            "standbyCell": self.standby_cell,
            "phases": self.phases,
            "budgetSeconds": self.budget_s,
            "success": self.success,
            "rolledBack": self.rolled_back,
        }


class FailoverOrchestrator:
    def __init__(
        self,
        budget: FailoverBudget | None = None,
        *,
        min_storage_free_ratio: float = 0.2,
        min_partition_free: int = 1,
    ) -> None:
        self.budget = budget or FailoverBudget()
        self._min_storage_free_ratio = min_storage_free_ratio
        self._min_partition_free = min_partition_free
        self.state: dict[str, CellState] = {}

    def state_of(self, cell_id: str) -> CellState:
        return self.state.get(cell_id, CellState.ACTIVE)

    def transition(self, cell_id: str, target: CellState) -> CellState:
        current = self.state_of(cell_id)
        if target not in _ALLOWED[current]:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                f"非法 Cell 状态转移 {current.value} -> {target.value}",
                details={"cellId": cell_id},
            )
        self.state[cell_id] = target
        return target

    def precheck(self, snapshot: CapacitySnapshot) -> None:
        """接管前置容量预检；不达标不切换。"""
        free_connections = snapshot.connections_capacity - snapshot.connections_used
        if free_connections < snapshot.device_requirement:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "备用 Cell 连接余量不足，拒绝接管",
                details={
                    "freeConnections": free_connections,
                    "required": snapshot.device_requirement,
                },
            )
        if snapshot.storage_free_ratio < self._min_storage_free_ratio:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "备用 Cell 存储余量不足，拒绝接管",
                details={"storageFreeRatio": snapshot.storage_free_ratio},
            )
        if snapshot.partition_free < self._min_partition_free:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "备用 Cell 分区余量不足，拒绝接管",
                details={"partitionFree": snapshot.partition_free},
            )

    def verify_budget(self, *, critical: bool = False) -> float:
        total = self.budget.total_s
        limit = self.budget.critical_tenant_rto_s if critical else self.budget.end_to_end_rto_s
        if total > limit:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "接管时间预算超出 RTO",
                details={"budgetSeconds": total, "limitSeconds": limit},
            )
        return total

    async def failover(
        self,
        cell_id: str,
        standby_cell: str,
        *,
        snapshot: CapacitySnapshot,
        freeze_route: Callable[[], Awaitable[None]],
        restore_metadata: Callable[[], Awaitable[None]],
        republish_route: Callable[[], Awaitable[None]],
        verify: Callable[[], Awaitable[bool]],
        critical: bool = False,
    ) -> FailoverResult:
        self.precheck(snapshot)
        budget = self.verify_budget(critical=critical)
        self.transition(cell_id, CellState.SUSPECT)
        self.transition(cell_id, CellState.FAILED)
        self.transition(cell_id, CellState.FAILOVER)
        result = FailoverResult(cell_id=cell_id, standby_cell=standby_cell, budget_s=budget)
        try:
            await freeze_route()
            result.phases.append("freeze_route")
            await restore_metadata()
            result.phases.append("restore_metadata")
            await republish_route()
            result.phases.append("republish_route")
            ok = await verify()
            result.phases.append("verify")
            if not ok:
                result.rolled_back = True
                self.transition(cell_id, CellState.ACTIVE)
                return result
        except Exception:
            result.rolled_back = True
            if self.state_of(cell_id) is CellState.FAILOVER:
                self.transition(cell_id, CellState.ACTIVE)
            raise
        self.transition(cell_id, CellState.DRAINING)
        result.success = True
        return result

    @staticmethod
    def assert_epoch(current_epoch: int, incoming_epoch: int) -> None:
        if incoming_epoch < current_epoch:
            raise AppError(
                ErrorCode.CELL_STALE_EPOCH,
                "旧 epoch 写入被拒绝",
                details={"currentEpoch": current_epoch, "incomingEpoch": incoming_epoch},
            )
