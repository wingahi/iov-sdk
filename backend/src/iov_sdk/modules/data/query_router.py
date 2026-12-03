"""query-router：按 Cell 路由并做 scatter-gather（《05》§1.10/§2.8）。

单设备路由到所属 Cell；多设备按 Cell 分组 fan-out。并发上限默认 17，
单 Cell 超时 ≤4 s，超预算返回 ``partial=true`` 与未覆盖 Cell 列表。
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable
from uuid import UUID

from iov_sdk.infra.clickhouse import ClickHouseClient


@dataclass
class ScatterResult:
    rows: list[dict[str, Any]] = field(default_factory=list)
    uncovered_cells: list[str] = field(default_factory=list)
    partial: bool = False


class QueryRouter:
    def __init__(
        self,
        client_for: Callable[[str], ClickHouseClient],
        cell_for_device: Callable[[UUID], str | None],
        *,
        concurrency: int = 17,
        cell_timeout_s: float = 4.0,
    ) -> None:
        self._client_for = client_for
        self._cell_for_device = cell_for_device
        self._semaphore = asyncio.Semaphore(concurrency)
        self._timeout = cell_timeout_s

    def group(self, device_ids: list[UUID]) -> dict[str, list[UUID]]:
        groups: dict[str, list[UUID]] = {}
        for device_id in device_ids:
            cell = self._cell_for_device(device_id)
            if cell is None:
                groups.setdefault("__unrouted__", []).append(device_id)
                continue
            groups.setdefault(cell, []).append(device_id)
        return groups

    async def scatter(
        self,
        groups: dict[str, list[UUID]],
        query_builder: Callable[[ClickHouseClient, str, list[UUID]], Awaitable[list[dict[str, Any]]]],
    ) -> ScatterResult:
        result = ScatterResult()

        async def run_cell(cell: str, device_ids: list[UUID]) -> None:
            if cell == "__unrouted__":
                result.uncovered_cells.append(cell)
                result.partial = True
                return
            async with self._semaphore:
                try:
                    client = self._client_for(cell)
                    rows = await asyncio.wait_for(
                        query_builder(client, cell, device_ids), timeout=self._timeout
                    )
                    result.rows.extend(rows)
                except Exception:  # noqa: BLE001 - 单 Cell 失败降级为部分结果
                    result.uncovered_cells.append(cell)
                    result.partial = True

        await asyncio.gather(*(run_cell(cell, ids) for cell, ids in groups.items()))
        return result
