"""设备证书与 mTLS 接入契约（camelCase JSON）。"""

from __future__ import annotations

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import Field

from iov_sdk.contracts.common import ApiModel


class CertificateIssueRequest(ApiModel):
    """csrPem 为空时由平台生成 EC/RSA 私钥并随响应一次性返回。"""

    csr_pem: str | None = Field(default=None, max_length=65536)
    key_type: Literal["ec", "rsa"] = "ec"
    validity_days: int | None = Field(default=None, ge=1, le=3650)


class CertificateRotateRequest(CertificateIssueRequest):
    pass


class CertificateRevokeRequest(ApiModel):
    reason: str = Field(default="unspecified", min_length=1, max_length=200)


class CertificateOut(ApiModel):
    cert_id: UUID
    tenant_id: UUID
    device_id: UUID
    serial_number: str
    fingerprint_sha256: str
    subject_cn: str
    status: str
    not_before: datetime
    not_after: datetime
    retained_until: datetime | None
    replaced_by: UUID | None
    issued_at: datetime
    revoked_at: datetime | None
    revoke_reason: str | None
    certificate_pem: str


class CertificateIssueOut(CertificateOut):
    chain_pem: str
    private_key_pem: str | None = None


class CertificateRotateOut(CertificateIssueOut):
    previous: CertificateOut


class CertificateListOut(ApiModel):
    items: list[CertificateOut]
    next_cursor: str | None = None


class DeviceCAOut(ApiModel):
    subject: str
    fingerprint_sha256: str
    not_before: datetime
    not_after: datetime
    certificate_pem: str


class DeviceAccessOut(ApiModel):
    device_id: UUID
    tenant_id: UUID
    device_key: str
    status: str
    cell_id: str
    epoch: int
    auth_method: str = "mtls"
    certificate_id: UUID
    fingerprint_sha256: str
    not_after: datetime
    server_time: datetime
