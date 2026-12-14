"""南向协议网关 API：实例、生命周期、点位映射、上行解码与下行编码。"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.responses import JSONResponse

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, limit_param, require_permission, tenant_scope
from iov_sdk.api.serializers import to_model
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.gateway import (
    ConnectionOut,
    DownlinkOut,
    DownlinkRequest,
    GatewayCreate,
    GatewayHealthOut,
    GatewayOut,
    GatewayUpdate,
    PointCreate,
    PointOut,
    PointUpdate,
    UplinkOut,
    UplinkRequest,
)
from iov_sdk.kernel import Principal
from iov_sdk.kernel.errors import AppError, ErrorCode

router = APIRouter(prefix="/v1", tags=["gateway"])


@router.post("/gateways", response_model=GatewayOut, status_code=201)
async def create_gateway(
    payload: GatewayCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> GatewayOut:
    row = await container.gateways.create(tenant_id, payload.model_dump(), actor=principal.subject)
    return to_model(GatewayOut, row)


@router.get("/gateways", response_model=Page[GatewayOut])
async def list_gateways(
    protocol: str | None = Query(default=None),
    status: str | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:read")),
    container: Container = Depends(get_container),
) -> Page[GatewayOut]:
    rows, next_cursor = await container.gateways.list(
        tenant_id, cursor, limit_param(limit), protocol=protocol, status=status
    )
    return Page[GatewayOut](items=[to_model(GatewayOut, row) for row in rows], next_cursor=next_cursor)


@router.get("/gateways/{gateway_id}", response_model=GatewayOut)
async def get_gateway(
    gateway_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:read")),
    container: Container = Depends(get_container),
) -> GatewayOut:
    row = await container.gateways.get(tenant_id, gateway_id)
    return to_model(GatewayOut, row)


@router.patch("/gateways/{gateway_id}", response_model=GatewayOut)
async def update_gateway(
    gateway_id: UUID,
    payload: GatewayUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> GatewayOut:
    row = await container.gateways.update(
        tenant_id, gateway_id, payload.model_dump(exclude_unset=True), actor=principal.subject
    )
    return to_model(GatewayOut, row)


@router.delete("/gateways/{gateway_id}", status_code=204)
async def delete_gateway(
    gateway_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.gateways.delete(tenant_id, gateway_id, actor=principal.subject)
    return Response(status_code=204)


@router.post("/gateways/{gateway_id}/start", response_model=GatewayOut)
async def start_gateway(
    gateway_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:control")),
    container: Container = Depends(get_container),
) -> GatewayOut:
    row = await container.gateways.start(tenant_id, gateway_id, actor=principal.subject)
    return to_model(GatewayOut, row)


@router.post("/gateways/{gateway_id}/stop", response_model=GatewayOut)
async def stop_gateway(
    gateway_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:control")),
    container: Container = Depends(get_container),
) -> GatewayOut:
    row = await container.gateways.stop(tenant_id, gateway_id, actor=principal.subject)
    return to_model(GatewayOut, row)


@router.get("/gateways/{gateway_id}/health", response_model=GatewayHealthOut)
async def gateway_health(
    gateway_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:read")),
    container: Container = Depends(get_container),
) -> GatewayHealthOut:
    row = await container.gateways.health(tenant_id, gateway_id)
    return GatewayHealthOut.model_validate(row)


@router.get("/gateways/{gateway_id}/connections", response_model=Page[ConnectionOut])
async def gateway_connections(
    gateway_id: UUID,
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:read")),
    container: Container = Depends(get_container),
) -> Page[ConnectionOut]:
    rows = await container.gateways.connections(tenant_id, gateway_id, limit_param(limit))
    return Page[ConnectionOut](items=[to_model(ConnectionOut, row) for row in rows], next_cursor=None)


@router.post("/gateways/{gateway_id}/points", response_model=PointOut, status_code=201)
async def create_point(
    gateway_id: UUID,
    payload: PointCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> PointOut:
    row = await container.gateways.create_point(
        tenant_id, gateway_id, payload.model_dump(), actor=principal.subject
    )
    return to_model(PointOut, row)


@router.get("/gateways/{gateway_id}/points", response_model=Page[PointOut])
async def list_points(
    gateway_id: UUID,
    device_key: str | None = Query(default=None, alias="deviceKey"),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:read")),
    container: Container = Depends(get_container),
) -> Page[PointOut]:
    rows = await container.gateways.list_points(tenant_id, gateway_id, device_key=device_key)
    return Page[PointOut](items=[to_model(PointOut, row) for row in rows], next_cursor=None)


@router.patch("/gateways/{gateway_id}/points/{point_id}", response_model=PointOut)
async def update_point(
    gateway_id: UUID,
    point_id: UUID,
    payload: PointUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> PointOut:
    row = await container.gateways.update_point(
        tenant_id, gateway_id, point_id, payload.model_dump(exclude_unset=True), actor=principal.subject
    )
    return to_model(PointOut, row)


@router.delete("/gateways/{gateway_id}/points/{point_id}", status_code=204)
async def delete_point(
    gateway_id: UUID,
    point_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.gateways.delete_point(tenant_id, gateway_id, point_id, actor=principal.subject)
    return Response(status_code=204)


@router.post("/gateways/{gateway_id}/uplink", response_model=UplinkOut)
async def gateway_uplink(
    gateway_id: UUID,
    payload: UplinkRequest,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:write")),
    container: Container = Depends(get_container),
) -> UplinkOut:
    row = await container.gateways.uplink(tenant_id, gateway_id, payload.model_dump())
    return UplinkOut.model_validate(row)


@router.post("/gateways/{gateway_id}/downlink", response_model=DownlinkOut)
async def gateway_downlink(
    gateway_id: UUID,
    payload: DownlinkRequest,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("gateway:control")),
    container: Container = Depends(get_container),
) -> DownlinkOut:
    row = await container.gateways.downlink(tenant_id, gateway_id, payload.model_dump())
    return DownlinkOut.model_validate(row)


@router.post("/gateways/{gateway_id}/ingest")
async def http_ingest(
    gateway_id: UUID,
    request: Request,
    container: Container = Depends(get_container),
) -> JSONResponse:
    """HTTP 设备真实接入端点：入口代理透传客户端证书，按设备身份校验。"""
    principal = await container.device_access.authenticate(request.headers)
    raw = await request.body()
    if len(raw) > container.settings.gateway_http_max_body_bytes:
        raise AppError(
            ErrorCode.EVT_PAYLOAD_TOO_LARGE,
            "HTTP 接入报文超过大小上限",
            details={
                "maxBytes": container.settings.gateway_http_max_body_bytes,
                "actual": len(raw),
            },
        )
    try:
        frame: Any = json.loads(raw.decode("utf-8")) if raw else None
    except (json.JSONDecodeError, UnicodeDecodeError):
        frame = raw.decode("utf-8", errors="replace")
    device = {
        "tenant_id": principal.tenant_id,
        "device_id": principal.device_id,
        "device_key": principal.device["device_key"],
    }
    row = await container.gateways.ingest_http(gateway_id, device, frame)
    return JSONResponse(status_code=202, content=_jsonable(row))


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {str(key): _jsonable(item) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(item) for item in value]
    if isinstance(value, UUID):
        return str(value)
    return value
