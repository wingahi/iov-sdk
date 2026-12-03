"""三级路由：一致性哈希环 → overlay 例外 → last-known Cell（《05》§5.2 R-02）。

last-known 仅当租约 epoch 与目标 Cell 当前 epoch 一致时可信；不能与路由表
自身版本号比较，否则会误判已迁移 Cell。缓存陈旧 >300 s 标记降级。
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Any
from uuid import UUID

from iov_sdk.kernel import hash64
from iov_sdk.kernel.errors import AppError, ErrorCode

_SERVABLE = {"ACTIVE", "SUSPECT", "FAILOVER"}


class NoAvailableCell(Exception):
    def __init__(self, device_id: str) -> None:
        self.device_id = device_id
        super().__init__(f"no available cell for {device_id}")


@dataclass
class RoutingTable:
    version: int = 0
    epoch: int = 0
    ring: list[tuple[int, int, str]] = field(default_factory=list)
    overlay: dict[str, tuple[str, int]] = field(default_factory=dict)
    cells: dict[str, dict[str, Any]] = field(default_factory=dict)
    fetched_at: float = field(default_factory=time.time)

    def _servable(self, cell: str) -> bool:
        state = self.cells.get(cell)
        return bool(state) and str(state.get("status", "ACTIVE")) in _SERVABLE

    def lookup(
        self,
        device_id: str,
        last_cell: str | None = None,
        lease_epoch: int | None = None,
    ) -> str:
        if (
            last_cell
            and lease_epoch is not None
            and self._servable(last_cell)
            and int(self.cells.get(last_cell, {}).get("epoch", -1)) == lease_epoch
        ):
            return last_cell
        overlay = self.overlay.get(device_id)
        if overlay is not None:
            cell, _ = overlay
            if self._servable(cell):
                return cell
        h = hash64(device_id)
        for start, end, cell in self.ring:
            if start <= h < end and self._servable(cell):
                return cell
        raise NoAvailableCell(device_id)

    def assign(self, device_id: str) -> tuple[str, int]:
        cell = self.lookup(device_id)
        return cell, int(self.cells.get(cell, {}).get("epoch", 0))


def build_ring(cells: dict[str, dict[str, Any]], *, replicas: int = 128) -> list[tuple[int, int, str]]:
    tokens: list[tuple[int, str]] = []
    for cell, state in cells.items():
        weight = max(1, int(state.get("weight", 1)))
        for index in range(replicas * weight):
            tokens.append((hash64(f"{cell}#{index}"), cell))
    tokens.sort()
    if not tokens:
        return []
    ring: list[tuple[int, int, str]] = []
    for index, (token, cell) in enumerate(tokens):
        start = token
        end = tokens[(index + 1) % len(tokens)][0]
        if index == len(tokens) - 1:
            end = 2**64
        ring.append((start, end, cell))
    return ring


class RoutingService:
    def __init__(self, *, max_staleness_s: int = 300) -> None:
        self.table = RoutingTable()
        self._max_staleness_s = max_staleness_s
        self._degraded = False

    def refresh(
        self,
        cells: list[dict[str, Any]],
        *,
        overlay: dict[str, tuple[str, int]] | None = None,
        version: int | None = None,
        epoch: int | None = None,
    ) -> RoutingTable:
        cell_map = {row["cell_id"]: row for row in cells}
        self.table = RoutingTable(
            version=version if version is not None else self.table.version + 1,
            epoch=epoch if epoch is not None else self.table.epoch,
            ring=build_ring(cell_map),
            overlay=overlay if overlay is not None else self.table.overlay,
            cells=cell_map,
            fetched_at=time.time(),
        )
        self._degraded = False
        return self.table

    @property
    def age_s(self) -> float:
        return time.time() - self.table.fetched_at

    @property
    def degraded(self) -> bool:
        return self.age_s > self._max_staleness_s

    def resolve(
        self, device_id: UUID | str, *, last_cell: str | None = None, lease_epoch: int | None = None
    ) -> str:
        try:
            return self.table.lookup(str(device_id), last_cell, lease_epoch)
        except NoAvailableCell as exc:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "路由表无可用 Cell",
                details={"deviceId": str(device_id)},
            ) from exc

    def assign(self, device_id: UUID | str) -> tuple[str, int]:
        try:
            return self.table.assign(str(device_id))
        except NoAvailableCell as exc:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "路由表无可用 Cell，拒绝分配",
                details={"deviceId": str(device_id)},
            ) from exc
