"""设备接入链路 API：mTLS 握手、心跳、配置拉取与 CRL 分发。"""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from fastapi import APIRouter, Depends, Request, Response

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container
from iov_sdk.api.serializers import config_delivery_out, lifecycle_out
from iov_sdk.contracts.catalog import DeviceLifecycleOut
from iov_sdk.contracts.certificates import DeviceAccessOut
from iov_sdk.contracts.governance import ConfigDeliveryOut
from iov_sdk.modules.iam.device_access import DevicePrincipal

router = APIRouter(prefix="/v1", tags=["device-access"])


async def require_device_mtls(
    request: Request,
    container: Container = Depends(get_container),
) -> DevicePrincipal:
    return await container.device_access.authenticate(request.headers)


@router.get("/device-ca/crl")
async def get_device_crl(container: Container = Depends(get_container)) -> Response:
    pem = await container.certificates.crl_pem()
    return Response(
        content=pem,
        media_type="application/pkix-crl",
        headers={"Content-Disposition": 'attachment; filename="device-ca.crl"'},
    )


@router.post("/device-access/handshake", response_model=DeviceAccessOut)
async def device_handshake(
    principal: DevicePrincipal = Depends(require_device_mtls),
) -> DeviceAccessOut:
    device = principal.device
    certificate = principal.certificate
    return DeviceAccessOut(
        device_id=principal.device_id,
        tenant_id=principal.tenant_id,
        device_key=device["device_key"],
        status=device["status"],
        cell_id=device["cell_id"],
        epoch=int(device.get("epoch", 0)),
        auth_method="mtls",
        certificate_id=certificate["cert_id"],
        fingerprint_sha256=certificate["fingerprint_sha256"],
        not_after=certificate["not_after"],
        server_time=datetime.now(UTC),
    )


@router.post("/device-access/heartbeat", response_model=DeviceLifecycleOut)
async def device_mtls_heartbeat(
    principal: DevicePrincipal = Depends(require_device_mtls),
    container: Container = Depends(get_container),
) -> DeviceLifecycleOut:
    row = await container.lifecycle.heartbeat(principal.tenant_id, principal.device_id)
    return lifecycle_out(row)


@router.get("/device-access/config", response_model=ConfigDeliveryOut)
async def device_mtls_config(
    principal: DevicePrincipal = Depends(require_device_mtls),
    container: Container = Depends(get_container),
) -> Any:
    device = principal.device
    result = await container.config.deliver(
        principal.tenant_id,
        target_type="DEVICE",
        target_id=str(principal.device_id),
        cell_id=device.get("cell_id"),
        site_id=device.get("site_id"),
        device_id=principal.device_id,
    )
    if result is None:
        return Response(status_code=204)
    return config_delivery_out(result["config"], result["delivery"])
