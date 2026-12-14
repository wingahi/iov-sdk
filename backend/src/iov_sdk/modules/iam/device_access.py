"""设备接入链路 mTLS 校验（《05》§5.3 R-03 鉴权本地化）。

入口 TLS 由 Nginx/Envoy 等代理终止，代理把客户端证书通过
``X-Client-Cert``（URL 编码 PEM，对应 Nginx ``$ssl_client_escaped_cert``）透传；
本模块完成证书链、有效期、CRL 新鲜度、deny list 与设备状态校验。
"""

from __future__ import annotations

import base64
import time
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import unquote
from uuid import UUID

from cryptography import x509

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import DeviceCertificateRepository, DeviceRegistryRepository
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.certificates import (
    CertificateAuthority,
    cert_fingerprint,
    cert_not_after,
)
from iov_sdk.modules.tenant_service import TenantService
from iov_sdk.settings import Settings

CRL_UPDATED_KEY = "auth:crl:updated_at"


def utcnow() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class DevicePrincipal:
    tenant_id: UUID
    device_id: UUID
    fingerprint_sha256: str
    certificate: dict
    device: dict


def extract_client_certificate(headers: Mapping[str, str], header_name: str) -> str:
    raw = headers.get(header_name) or headers.get(header_name.lower())
    if not raw:
        raise AppError(
            ErrorCode.AUTH_INVALID_TOKEN,
            "缺少客户端证书",
            details={"reason": "client_cert_missing", "header": header_name},
        )
    value = unquote(raw).strip()
    if "\\n" in value:
        value = value.replace("\\n", "\n")
    if "BEGIN CERTIFICATE" not in value:
        try:
            value = base64.b64decode(value, validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError) as exc:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书编码非法",
                details={"reason": "client_cert_invalid"},
            ) from exc
    if "BEGIN CERTIFICATE" not in value:
        raise AppError(
            ErrorCode.AUTH_INVALID_TOKEN,
            "客户端证书 PEM 非法",
            details={"reason": "client_cert_invalid"},
        )
    return value


class DeviceAccessService:
    def __init__(
        self,
        ca: CertificateAuthority,
        cert_repo: DeviceCertificateRepository,
        registry_repo: DeviceRegistryRepository,
        tenants: TenantService,
        redis: RedisStore,
        settings: Settings,
    ) -> None:
        self._ca = ca
        self._repo = cert_repo
        self._registry = registry_repo
        self._tenants = tenants
        self._redis = redis
        self._settings = settings

    async def authenticate(self, headers: Mapping[str, str]) -> DevicePrincipal:
        pem = extract_client_certificate(headers, self._settings.device_mtls_cert_header)
        try:
            cert = x509.load_pem_x509_certificate(pem.encode("utf-8"))
        except (ValueError, TypeError) as exc:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书无法解析",
                details={"reason": "client_cert_invalid"},
            ) from exc
        try:
            self._ca.verify_device_certificate(cert)
        except ValueError as exc:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书不受信任",
                details={"reason": "client_cert_untrusted", "detail": str(exc)},
            ) from exc

        await self._ensure_crl_fresh()
        fingerprint = cert_fingerprint(cert)
        try:
            denied = await self._redis.is_denied(fingerprint)
        except AppError as exc:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "deny list 不可用，拒绝新会话",
                details={"dependency": "deny_list"},
            ) from exc
        if denied:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书已吊销",
                details={"reason": "certificate_revoked"},
            )

        row = await self._repo.get_by_fingerprint(fingerprint)
        if row is None:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书未登记",
                details={"reason": "certificate_unknown"},
            )
        now = utcnow()
        status = row["status"]
        if status == "REVOKED" or row.get("revoked_at") is not None:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书已吊销",
                details={"reason": "certificate_revoked"},
            )
        if status == "EXPIRED" or now > cert_not_after(cert):
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "客户端证书已过期",
                details={"reason": "certificate_expired"},
            )
        retained_until = row.get("retained_until")
        if status == "ROTATING" and retained_until is not None and now > retained_until:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "轮换双信任窗口已结束",
                details={"reason": "certificate_rotation_expired"},
            )

        tenant_id = UUID(str(row["tenant_id"]))
        device_id = UUID(str(row["device_id"]))
        await self._tenants.assert_active(tenant_id)
        device = await self._registry.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "证书关联设备不存在",
                details={"deviceId": str(device_id)},
            )
        if device.get("status") == "RETIRED":
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已退役，禁止接入",
                details={"deviceId": str(device_id), "status": device.get("status")},
            )
        return DevicePrincipal(
            tenant_id=tenant_id,
            device_id=device_id,
            fingerprint_sha256=fingerprint,
            certificate=row,
            device=device,
        )

    async def _ensure_crl_fresh(self) -> None:
        try:
            raw = await self._redis.get_str(CRL_UPDATED_KEY)
        except AppError as exc:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "CRL 同步状态不可用，拒绝新会话",
                details={"dependency": "crl"},
            ) from exc
        if not raw:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "CRL 尚未同步，拒绝新会话",
                details={"dependency": "crl"},
            )
        try:
            updated_at = int(raw)
        except ValueError as exc:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "CRL 时间戳非法，拒绝新会话",
                details={"dependency": "crl"},
            ) from exc
        if int(time.time()) - updated_at > self._settings.crl_max_age_s:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "CRL 陈旧，拒绝新会话",
                details={"dependency": "crl", "maxAgeSeconds": self._settings.crl_max_age_s},
            )
