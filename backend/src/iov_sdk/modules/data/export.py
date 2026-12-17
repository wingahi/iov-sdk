"""异步导出：分片查询、脱敏、Parquet/JSON、签名 URL 与上限控制（《05》§1.10）。"""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from typing import Any
from uuid import UUID

from iov_sdk.infra.clickhouse import ClickHouseClient
from iov_sdk.infra.objectstore import ObjectStore
from iov_sdk.infra.repo import (
    AuditRepository,
    DeviceRegistryRepository,
    ExportTaskRepository,
    MaskingPolicyRepository,
    TenantRepository,
)
from iov_sdk.kernel import iso
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.data.masking import apply_masking, build_policies
from iov_sdk.settings import Settings


class ExportService:
    def __init__(
        self,
        settings: Settings,
        repo: ExportTaskRepository,
        clickhouse: ClickHouseClient,
        store: ObjectStore,
        registry: DeviceRegistryRepository,
        tenants: TenantRepository,
        masking: MaskingPolicyRepository,
        audit: AuditRepository,
    ) -> None:
        self._settings = settings
        self._repo = repo
        self._ch = clickhouse
        self._store = store
        self._registry = registry
        self._tenants = tenants
        self._masking = masking
        self._audit = audit

    async def create(self, tenant_id: UUID, payload: dict[str, Any], *, roles: list[str], actor: str) -> dict[str, Any]:
        data_type = payload["data_type"]
        count = await self._estimate(
            tenant_id, data_type, payload["from_time"], payload["to_time"], payload.get("device_ids", [])
        )
        if count > self._settings.export_max_rows:
            raise AppError(
                ErrorCode.EXPORT_LIMIT_EXCEEDED,
                "导出行数超过上限，请缩小范围",
                details={"rows": count, "maxRows": self._settings.export_max_rows},
            )
        request = {**payload, "roles": roles}
        task = await self._repo.create(tenant_id, data_type, payload["format"], request)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="export.create",
            target=f"export/{task['task_id']}",
            result="SUCCESS",
            security_critical=data_type in ("audit", "events", "alarms"),
            after={"dataType": data_type, "rows": count},
        )
        return task

    async def _estimate(
        self,
        tenant_id: UUID,
        data_type: str,
        from_time: datetime,
        to_time: datetime,
        device_ids: list[UUID],
    ) -> int:
        if data_type == "devices":
            return await self._tenants.count_devices(tenant_id)
        if data_type == "audit":
            # 审计走 PostgreSQL，按导出上限收敛，避免全表 count。
            return 0
        table = "event" if data_type in ("events", "telemetry") else "alarm"
        ts_column = "server_ts" if table == "event" else "first_seen"
        clauses = [
            f"tenant_id = '{tenant_id}'",
            f"{ts_column} >= '{_dt(from_time)}'",
            f"{ts_column} <= '{_dt(to_time)}'",
        ]
        if table == "event" and data_type == "telemetry":
            clauses.append("event_type = 'telemetry'")
        if device_ids:
            ids = ", ".join(f"'{item}'" for item in device_ids)
            clauses.append(f"device_id IN ({ids})")
        rows = await self._ch.query(f"SELECT count() AS c FROM {table} WHERE " + " AND ".join(clauses))
        return int(rows[0]["c"]) if rows else 0

    async def run_pending(self, limit: int = 10) -> int:
        tasks = await self._repo.pending(limit)
        processed = 0
        for task in tasks:
            try:
                await self._run_task(task)
                processed += 1
            except AppError as exc:
                await self._repo.update(
                    task["task_id"],
                    status="FAILED",
                    error={"code": exc.code, "message": exc.message},
                )
            except Exception as exc:  # noqa: BLE001 - 任务失败必须落库，不静默
                await self._repo.update(
                    task["task_id"],
                    status="FAILED",
                    error={"code": ErrorCode.INTERNAL_ERROR.value, "message": str(exc)},
                )
        return processed

    async def _run_task(self, task: dict[str, Any]) -> None:
        await self._repo.update(task["task_id"], status="RUNNING")
        request = task["request"]
        tenant_id = task["tenant_id"]
        rows = await self._collect(tenant_id, task["data_type"], request)
        policies = build_policies(await self._masking.list(tenant_id))
        roles = set(request.get("roles") or [])
        masked, _ = apply_masking(rows, policies, roles)

        if task["format"] == "parquet":
            body = _to_parquet(_serializable(masked))
            extension = "parquet"
            content_type = "application/octet-stream"
        else:
            body = json.dumps(masked, ensure_ascii=False, default=str).encode("utf-8")
            extension = "json"
            content_type = "application/json"

        key = f"exports/{tenant_id}/{task['task_id']}.{extension}"
        current = await self._repo.get(tenant_id, task["task_id"])
        if current is None or current["status"] == "CANCELED":
            # 任务已被取消/删除：不再产出与上传对象，避免取消后仍生成产物
            return
        await self._store.put_bytes(self._settings.s3_bucket_archive, key, body, content_type=content_type)
        url = await self._store.presigned_url(self._settings.s3_bucket_archive, key)
        await self._repo.update(
            task["task_id"],
            status="COMPLETED",
            row_count=len(masked),
            object_key=key,
            download_url=url,
        )

    async def _collect(self, tenant_id: UUID, data_type: str, request: dict[str, Any]) -> list[dict[str, Any]]:
        if data_type == "devices":
            rows: list[dict[str, Any]] = []
            cursor: str | None = None
            while len(rows) < self._settings.export_max_rows:
                page, cursor = await self._registry.list_devices(
                    tenant_id, status=None, site_id=None, cell_id=None, cursor=cursor, limit=1000
                )
                rows.extend(page)
                if not cursor:
                    break
            return rows[: self._settings.export_max_rows]
        if data_type == "audit":
            return await self._audit.query(
                tenant_id,
                from_time=_as_dt(request.get("from_time")),
                to_time=_as_dt(request.get("to_time")),
                cursor=None,
                limit=self._settings.export_max_rows,
            )
        table = "event" if data_type in ("events", "telemetry") else "alarm"
        ts_column = "server_ts" if table == "event" else "first_seen"
        clauses = [
            f"tenant_id = '{tenant_id}'",
            f"{ts_column} >= '{_dt(_as_dt(request['from_time']))}'",
            f"{ts_column} <= '{_dt(_as_dt(request['to_time']))}'",
        ]
        if data_type == "telemetry":
            clauses.append("event_type = 'telemetry'")
        device_ids = request.get("device_ids") or []
        if device_ids:
            ids = ", ".join(f"'{item}'" for item in device_ids)
            clauses.append(f"device_id IN ({ids})")
        sql = (
            f"SELECT * FROM {table} FINAL WHERE "
            + " AND ".join(clauses)
            + f" ORDER BY {ts_column} DESC LIMIT {self._settings.export_max_rows}"
        )
        rows = await self._ch.query(sql)
        for row in rows:
            for key, value in list(row.items()):
                if isinstance(value, datetime):
                    row[key] = iso(value)
        return rows

    async def get(self, tenant_id: UUID, task_id: UUID) -> dict[str, Any]:
        task = await self._repo.get(tenant_id, task_id)
        if task is None:
            raise AppError(ErrorCode.EXPORT_NOT_FOUND, "导出任务不存在", details={"taskId": str(task_id)})
        return task

    async def cancel(self, tenant_id: UUID, task_id: UUID, *, actor: str) -> dict[str, Any]:
        task = await self.get(tenant_id, task_id)
        if task["status"] not in ("PENDING", "RUNNING") or not await self._repo.cancel(task_id):
            raise AppError(
                ErrorCode.EXPORT_INVALID_STATE,
                "仅进行中的导出任务可取消",
                details={"taskId": str(task_id), "status": task["status"]},
            )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="export.cancel",
            target=f"export/{task_id}",
            result="SUCCESS",
            security_critical=False,
            before={"status": task["status"]},
            after={"status": "CANCELED"},
        )
        return await self.get(tenant_id, task_id)

    async def delete(self, tenant_id: UUID, task_id: UUID, *, actor: str) -> None:
        task = await self.get(tenant_id, task_id)
        if task["status"] in ("PENDING", "RUNNING"):
            raise AppError(
                ErrorCode.EXPORT_INVALID_STATE,
                "进行中的导出任务需先取消再删除",
                details={"taskId": str(task_id), "status": task["status"]},
            )
        object_key = task.get("object_key")
        if object_key:
            await self._store.delete(self._settings.s3_bucket_archive, object_key)
        await self._repo.delete(task_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="export.delete",
            target=f"export/{task_id}",
            result="SUCCESS",
            security_critical=False,
            before={"status": task["status"], "objectKey": object_key},
        )

    async def list_for_tenant(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_for_tenant(tenant_id, cursor, limit)


def _dt(value: datetime | str) -> str:
    return _as_dt(value).astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def _as_dt(value: Any) -> datetime:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    return datetime.fromisoformat(str(value).replace("Z", "+00:00"))


def _serializable(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    serialized: list[dict[str, Any]] = []
    for row in rows:
        serialized.append(
            {
                key: (
                    value.isoformat()
                    if isinstance(value, datetime)
                    else str(value)
                    if isinstance(value, UUID)
                    else value
                )
                for key, value in row.items()
            }
        )
    return serialized


def _to_parquet(rows: list[dict[str, Any]]) -> bytes:
    try:
        import pyarrow as pa
        import pyarrow.parquet as pq
    except ImportError as exc:
        raise AppError(
            ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
            "pyarrow 不可用，无法生成 Parquet",
            details={"dependency": "pyarrow"},
        ) from exc
    table = pa.Table.from_pylist(rows) if rows else pa.table({})
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()
