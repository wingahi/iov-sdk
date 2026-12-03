"""data-service：热/冷查询、跨 Cell fan-out 与分级脱敏（《05》§1.10/§2.8）。

热/温数据走 ClickHouse；超过温层保留期时回落到对象存储 Parquet 归档。
查询超时返回 ``QUERY_TIMEOUT``；跨 Cell 超出预算返回 ``partial=true``。
"""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from iov_sdk.infra.clickhouse import ClickHouseClient
from iov_sdk.infra.objectstore import ObjectStore
from iov_sdk.infra.repo import DeviceRegistryRepository, MaskingPolicyRepository
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.data.masking import apply_masking, build_policies
from iov_sdk.modules.data.query_router import QueryRouter
from iov_sdk.settings import Settings


def _q(value: Any) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, (int, float)):
        return str(value)
    return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"


def _dt(value: datetime) -> str:
    return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


class DataService:
    def __init__(
        self,
        clickhouse: ClickHouseClient,
        router: QueryRouter,
        masking: MaskingPolicyRepository,
        registry: DeviceRegistryRepository,
        store: ObjectStore,
        settings: Settings,
    ) -> None:
        self._ch = clickhouse
        self._router = router
        self._masking = masking
        self._registry = registry
        self._store = store
        self._settings = settings

    async def _policies(self, tenant_id: UUID) -> list:
        return build_policies(await self._masking.list(tenant_id))

    async def query_events(
        self,
        tenant_id: UUID,
        *,
        device_ids: list[UUID],
        event_type: str | None,
        from_time: datetime,
        to_time: datetime,
        limit: int,
        roles: set[str],
    ) -> dict[str, Any]:
        self._validate_range(from_time, to_time)
        if device_ids:
            groups = self._router.group(device_ids)
            scattered = await self._router.scatter(
                groups,
                lambda client, cell, ids: self._query_events_cell(
                    client, tenant_id, ids, event_type, from_time, to_time, limit
                ),
            )
            rows, partial, uncovered = scattered.rows, scattered.partial, scattered.uncovered_cells
        else:
            rows = await self._query_events_cell(
                self._ch, tenant_id, [], event_type, from_time, to_time, limit
            )
            partial, uncovered = False, []

        rows.sort(key=lambda item: str(item.get("server_ts")), reverse=True)
        rows = rows[:limit]
        if not rows and from_time < datetime.now(UTC) - timedelta(
            days=self._settings.telemetry_hot_days + self._settings.telemetry_warm_days
        ):
            rows = await self._query_cold(tenant_id, "events", from_time, to_time, limit)
        masked, hits = apply_masking(rows, await self._policies(tenant_id), roles)
        return {
            "items": masked,
            "partial": partial,
            "uncovered_cells": uncovered,
            "masking_hits": hits,
        }

    async def _query_events_cell(
        self,
        client: ClickHouseClient,
        tenant_id: UUID,
        device_ids: list[UUID],
        event_type: str | None,
        from_time: datetime,
        to_time: datetime,
        limit: int,
    ) -> list[dict[str, Any]]:
        clauses = [
            f"tenant_id = {_q(tenant_id)}",
            "is_current = 1",
            f"server_ts >= {_q(_dt(from_time))}",
            f"server_ts <= {_q(_dt(to_time))}",
        ]
        if device_ids:
            ids = ", ".join(_q(item) for item in device_ids)
            clauses.append(f"device_id IN ({ids})")
        if event_type:
            clauses.append(f"event_type = {_q(event_type)}")
        sql = (
            "SELECT event_id, tenant_id, device_id, device_key, event_type, event_key, level, "
            "device_ts, server_ts, model_id, model_version, mapping_version, schema_version, "
            "raw_code, payload, raw_ref, replay_of, is_current FROM event FINAL WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY server_ts DESC LIMIT {int(limit)}"
        )
        try:
            rows = await client.query(sql)
        except AppError as exc:
            if exc.code == ErrorCode.SYS_DEPENDENCY_UNAVAILABLE.value:
                raise AppError(ErrorCode.QUERY_TIMEOUT, "查询超时，请缩小范围") from exc
            raise
        for row in rows:
            if isinstance(row.get("payload"), str):
                try:
                    row["payload"] = json.loads(row["payload"])
                except json.JSONDecodeError:
                    pass
        return rows

    async def query_alarms(
        self,
        tenant_id: UUID,
        *,
        device_ids: list[UUID],
        state: str | None,
        level: str | None,
        from_time: datetime,
        to_time: datetime,
        limit: int,
        roles: set[str],
    ) -> dict[str, Any]:
        self._validate_range(from_time, to_time)
        clauses = [
            f"tenant_id = {_q(tenant_id)}",
            f"first_seen >= {_q(_dt(from_time))}",
            f"first_seen <= {_q(_dt(to_time))}",
        ]
        if device_ids:
            ids = ", ".join(_q(item) for item in device_ids)
            clauses.append(f"device_id IN ({ids})")
        if state:
            clauses.append(f"state = {_q(state)}")
        if level:
            clauses.append(f"level = {_q(level)}")
        sql = (
            "SELECT * FROM alarm FINAL WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY last_seen DESC LIMIT {int(limit)}"
        )
        rows = await self._ch.query(sql)
        masked, hits = apply_masking(rows, await self._policies(tenant_id), roles)
        return {"items": masked, "partial": False, "uncovered_cells": [], "masking_hits": hits}

    async def _query_cold(
        self,
        tenant_id: UUID,
        data_type: str,
        from_time: datetime,
        to_time: datetime,
        limit: int,
    ) -> list[dict[str, Any]]:
        """从对象存储 Parquet 归档读取；缺少归档配置时显式失败。"""
        prefix = f"archive/{tenant_id}/{data_type}/"
        keys = await self._store.list_keys(self._settings.s3_bucket_archive, prefix, limit=1000)
        if not keys:
            return []
        try:
            import pyarrow.parquet as pq
        except ImportError as exc:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "pyarrow 不可用，无法查询冷数据",
                details={"dependency": "pyarrow"},
            ) from exc
        rows: list[dict[str, Any]] = []
        for key in keys:
            body = await self._store.get_bytes(self._settings.s3_bucket_archive, key)
            table = pq.read_table(io.BytesIO(body))
            for record in table.to_pylist():
                ts = record.get("server_ts") or record.get("first_seen")
                if ts is not None and not (from_time <= _coerce_dt(ts) <= to_time):
                    continue
                rows.append(record)
                if len(rows) >= limit:
                    return rows
        return rows

    def _validate_range(self, from_time: datetime, to_time: datetime) -> None:
        if from_time >= to_time:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "fromTime 必须早于 toTime")
        budget = timedelta(seconds=self._settings.data_query_timeout_s)
        if to_time - from_time > timedelta(days=365):
            raise AppError(
                ErrorCode.QUERY_TIMEOUT,
                "查询范围过大，请缩小到 365 天内",
                details={"maxRangeDays": 365, "budgetSeconds": budget.total_seconds()},
            )


def _coerce_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
