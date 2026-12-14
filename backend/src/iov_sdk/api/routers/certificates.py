"""设备证书管理 API：签发、查询、轮换、吊销与 CA 信息（§1.18）。"""

from __future__ import annotations

from uuid import UUID

from fastapi import APIRouter, Depends, Query

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import (
    certificate_issue_out,
    certificate_out,
    certificate_rotate_out,
)
from iov_sdk.contracts.certificates import (
    CertificateIssueOut,
    CertificateIssueRequest,
    CertificateListOut,
    CertificateOut,
    CertificateRevokeRequest,
    CertificateRotateOut,
    CertificateRotateRequest,
    DeviceCAOut,
)
from iov_sdk.kernel import Principal

router = APIRouter(prefix="/v1", tags=["device-certificates"])


@router.get("/device-ca", response_model=DeviceCAOut)
async def get_device_ca(
    _: Principal = Depends(require_permission("device_certificate:read")),
    container: Container = Depends(get_container),
) -> DeviceCAOut:
    return DeviceCAOut(**container.certificates.ca_info())


@router.post(
    "/devices/{device_id}/certificates",
    response_model=CertificateIssueOut,
    status_code=201,
)
async def issue_device_certificate(
    device_id: UUID,
    payload: CertificateIssueRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_certificate:issue")),
    container: Container = Depends(get_container),
) -> CertificateIssueOut:
    row, private_key = await container.certificates.issue(
        tenant_id,
        device_id,
        csr_pem=payload.csr_pem,
        key_type=payload.key_type,
        validity_days=payload.validity_days,
        actor=principal.subject,
    )
    return certificate_issue_out(
        row,
        chain_pem=container.certificates.chain_pem(),
        private_key_pem=private_key,
    )


@router.post(
    "/devices/{device_id}/certificates/rotate",
    response_model=CertificateRotateOut,
    status_code=201,
)
async def rotate_device_certificate(
    device_id: UUID,
    payload: CertificateRotateRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_certificate:rotate")),
    container: Container = Depends(get_container),
) -> CertificateRotateOut:
    row, private_key, previous = await container.certificates.rotate(
        tenant_id,
        device_id,
        csr_pem=payload.csr_pem,
        key_type=payload.key_type,
        validity_days=payload.validity_days,
        actor=principal.subject,
    )
    return certificate_rotate_out(
        row,
        previous,
        chain_pem=container.certificates.chain_pem(),
        private_key_pem=private_key,
    )


@router.post(
    "/devices/{device_id}/certificates/{cert_id}/revoke",
    response_model=CertificateOut,
)
async def revoke_device_certificate(
    device_id: UUID,
    cert_id: UUID,
    payload: CertificateRevokeRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("device_certificate:revoke")),
    container: Container = Depends(get_container),
) -> CertificateOut:
    row = await container.certificates.revoke(
        tenant_id,
        device_id,
        cert_id,
        reason=payload.reason,
        actor=principal.subject,
    )
    return certificate_out(row)


@router.get(
    "/devices/{device_id}/certificates",
    response_model=CertificateListOut,
)
async def list_device_certificates(
    device_id: UUID,
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device_certificate:read")),
    container: Container = Depends(get_container),
) -> CertificateListOut:
    rows, next_cursor = await container.certificates.list(
        tenant_id, device_id, cursor, limit_param(limit)
    )
    return CertificateListOut(
        items=[certificate_out(row) for row in rows], next_cursor=next_cursor
    )


@router.get(
    "/devices/{device_id}/certificates/{cert_id}",
    response_model=CertificateOut,
)
async def get_device_certificate(
    device_id: UUID,
    cert_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("device_certificate:read")),
    container: Container = Depends(get_container),
) -> CertificateOut:
    row = await container.certificates.get(tenant_id, device_id, cert_id)
    return certificate_out(row)
