"""系统 API：存活/就绪、指标与连接寻址（内部使用）。"""

from __future__ import annotations

from typing import Any

from fastapi import APIRouter, Depends, Query
from fastapi.responses import Response

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container
from iov_sdk.modules.observability.metrics import render_metrics

router = APIRouter(tags=["system"])


@router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@router.get("/readyz")
async def readyz(container: Container = Depends(get_container)) -> dict[str, Any]:
    consumer = container.raw_consumer.status()
    # 运行时开关已开启但消费者任务不存活时，就绪状态降级，避免“开关打开但无人消费”。
    degraded = bool(consumer["enabled"]) and not bool(consumer["running"])
    return {
        "status": "degraded" if degraded else "ready",
        "cellId": container.settings.cell_id,
        "region": container.settings.region,
        "degradeLevel": container.degrade.state.level.value,
        "routingTableVersion": container.routing.table.version,
        "routingCacheAgeSeconds": round(container.routing.age_s, 1),
        "rawConsumer": {
            "enabled": consumer["enabled"],
            "running": consumer["running"],
            "ready": consumer["ready"],
            "lag": consumer["lag"],
            "processingRate": consumer["processing_rate"],
            "errorRate": consumer["error_rate"],
        },
    }


@router.get("/metrics")
async def metrics() -> Response:
    return Response(content=render_metrics(), media_type="text/plain; version=0.0.4")


@router.get("/v1/connection/address")
async def connection_address(
    protocol: str = Query(default="mqtt5"),
    device_id: str = Query(alias="deviceId"),
    current_cell: str | None = Query(default=None, alias="currentCell"),
    last_cell: str | None = Query(default=None, alias="lastCell"),
    lease_epoch: int | None = Query(default=None, alias="leaseEpoch"),
    container: Container = Depends(get_container),
) -> dict[str, Any]:
    decision = container.addressing.resolve(
        protocol=protocol,
        device_id=device_id,
        current_cell=current_cell,
        last_cell=last_cell,
        lease_epoch=lease_epoch,
    )
    return decision.as_dict()
