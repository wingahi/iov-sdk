"""设备证书生命周期与 CA（《05》§1.18、§5.3 R-03）。

职责：
- 加载平台设备 CA（PEM 直接注入或文件挂载）；
- 为设备签发/轮换 X.509 客户端证书，支持设备自持私钥（CSR）或服务端一次性生成；
- 吊销证书并写入 deny list（≤30 s 生效）；生成 CA 级 CRL；
- 私钥永不落库，服务端生成的私钥仅在签发响应中返回一次。
"""

from __future__ import annotations

import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import UUID

from cryptography import x509
from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec, padding, rsa
from cryptography.x509.oid import ExtendedKeyUsageOID, ExtensionOID, NameOID, ObjectIdentifier

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import (
    AuditRepository,
    DeviceCertificateRepository,
    DeviceRegistryRepository,
)
from iov_sdk.kernel import uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings

DEVICE_URI_PREFIX = "urn:iov:device:"
TENANT_URI_PREFIX = "urn:iov:tenant:"
_ALLOWED_EC_CURVES = {"secp256r1", "secp384r1"}


def utcnow() -> datetime:
    return datetime.now(UTC)


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def cert_not_before(cert: x509.Certificate) -> datetime:
    value = getattr(cert, "not_valid_before_utc", None)
    return _aware(value if value is not None else cert.not_valid_before)


def cert_not_after(cert: x509.Certificate) -> datetime:
    value = getattr(cert, "not_valid_after_utc", None)
    return _aware(value if value is not None else cert.not_valid_after)


def cert_fingerprint(cert: x509.Certificate) -> str:
    return cert.fingerprint(hashes.SHA256()).hex()


def _read_pem(value: str, path: str, name: str) -> str:
    if value:
        return value
    if not path:
        raise AppError(
            ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
            f"{name} 未配置",
            details={"dependency": name},
        )
    try:
        return Path(path).read_text(encoding="utf-8")
    except OSError as exc:
        raise AppError(
            ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
            f"{name} 文件不可读",
            details={"dependency": name, "path": path, "reason": str(exc)},
        ) from exc


def _validate_device_public_key(public_key: Any) -> None:
    if isinstance(public_key, rsa.RSAPublicKey):
        if public_key.key_size < 2048:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "设备 RSA 公钥长度不足 2048 位",
                details={"keySize": public_key.key_size},
            )
        return
    if isinstance(public_key, ec.EllipticCurvePublicKey):
        if public_key.curve.name not in _ALLOWED_EC_CURVES:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "设备 EC 曲线不受支持",
                details={"curve": public_key.curve.name, "allowed": sorted(_ALLOWED_EC_CURVES)},
            )
        return
    raise AppError(
        ErrorCode.INVALID_ARGUMENT,
        "设备公钥算法不受支持（仅 RSA/ECDSA）",
        details={"keyType": type(public_key).__name__},
    )


def _verify_signed_by(cert: x509.Certificate, issuer: x509.Certificate) -> None:
    if cert.issuer != issuer.subject:
        raise ValueError("issuer mismatch")
    public_key = issuer.public_key()
    try:
        if isinstance(public_key, rsa.RSAPublicKey):
            public_key.verify(
                cert.signature,
                cert.tbs_certificate_bytes,
                padding.PKCS1v15(),
                cert.signature_hash_algorithm,
            )
        elif isinstance(public_key, ec.EllipticCurvePublicKey):
            public_key.verify(
                cert.signature,
                cert.tbs_certificate_bytes,
                ec.ECDSA(cert.signature_hash_algorithm),
            )
        else:
            raise ValueError("unsupported CA key type")
    except InvalidSignature as exc:
        raise ValueError("signature invalid") from exc


def _check_extension(cert: x509.Certificate, oid: ObjectIdentifier, name: str) -> Any:
    try:
        return cert.extensions.get_extension_for_oid(oid).value
    except x509.ExtensionNotFound as exc:
        raise ValueError(f"missing extension {name}") from exc


class CertificateAuthority:
    """平台设备 CA：签发客户端证书、验证证书链并生成 CRL。"""

    def __init__(self, cert_pem: str, key_pem: str) -> None:
        try:
            self._cert = x509.load_pem_x509_certificate(cert_pem.encode("utf-8"))
            private_key = serialization.load_pem_private_key(
                key_pem.encode("utf-8"), password=None
            )
        except (ValueError, TypeError) as exc:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "设备 CA 证书或私钥 PEM 非法",
                details={"dependency": "device_ca"},
            ) from exc
        if not isinstance(private_key, (rsa.RSAPrivateKey, ec.EllipticCurvePrivateKey)):
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "设备 CA 私钥算法不受支持",
                details={"dependency": "device_ca"},
            )
        self._key = private_key
        try:
            constraints = _check_extension(
                self._cert, ExtensionOID.BASIC_CONSTRAINTS, "basicConstraints"
            )
            usage = _check_extension(
                self._cert, ExtensionOID.KEY_USAGE, "keyUsage"
            )
        except ValueError as exc:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "设备 CA 证书缺少 CA 扩展",
                details={"dependency": "device_ca", "reason": str(exc)},
            ) from exc
        if not constraints.ca or not usage.key_cert_sign:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "设备 CA 证书不具备签发能力",
                details={"dependency": "device_ca"},
            )
        if (
            private_key.public_key().public_bytes(
                serialization.Encoding.DER,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
            != self._cert.public_key().public_bytes(
                serialization.Encoding.DER,
                serialization.PublicFormat.SubjectPublicKeyInfo,
            )
        ):
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "设备 CA 证书与私钥不匹配",
                details={"dependency": "device_ca"},
            )

    @classmethod
    def from_settings(cls, settings: Settings) -> CertificateAuthority:
        cert_pem = _read_pem(
            settings.device_ca_cert_pem, settings.device_ca_cert_file, "IOV_DEVICE_CA_CERT"
        )
        key_pem = _read_pem(
            settings.device_ca_key_pem, settings.device_ca_key_file, "IOV_DEVICE_CA_KEY"
        )
        return cls(cert_pem, key_pem)

    @property
    def certificate(self) -> x509.Certificate:
        return self._cert

    @property
    def pem(self) -> str:
        return self._cert.public_bytes(serialization.Encoding.PEM).decode("ascii")

    @property
    def fingerprint_sha256(self) -> str:
        return cert_fingerprint(self._cert)

    def describe(self) -> dict[str, Any]:
        return {
            "subject": self._cert.subject.rfc4514_string(),
            "fingerprint_sha256": self.fingerprint_sha256,
            "not_before": cert_not_before(self._cert),
            "not_after": cert_not_after(self._cert),
            "certificate_pem": self.pem,
        }

    def generate_keypair(self, key_type: str) -> tuple[Any, str]:
        if key_type == "rsa":
            private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        elif key_type == "ec":
            private_key = ec.generate_private_key(ec.SECP256R1())
        else:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "keyType 仅支持 ec/rsa",
                details={"keyType": key_type},
            )
        private_pem = private_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        ).decode("ascii")
        return private_key.public_key(), private_pem

    def sign(
        self,
        public_key: Any,
        *,
        tenant_id: UUID,
        device_id: UUID,
        validity_days: int,
    ) -> x509.Certificate:
        _validate_device_public_key(public_key)
        now = utcnow()
        not_before = now - timedelta(minutes=1)
        not_after = now + timedelta(days=validity_days)
        subject = x509.Name(
            [
                x509.NameAttribute(NameOID.COMMON_NAME, f"device:{device_id}"),
                x509.NameAttribute(NameOID.ORGANIZATION_NAME, "IOV-SDK"),
            ]
        )
        san = x509.SubjectAlternativeName(
            [
                x509.UniformResourceIdentifier(f"{DEVICE_URI_PREFIX}{device_id}"),
                x509.UniformResourceIdentifier(f"{TENANT_URI_PREFIX}{tenant_id}"),
            ]
        )
        is_rsa = isinstance(public_key, rsa.RSAPublicKey)
        builder = (
            x509.CertificateBuilder()
            .subject_name(subject)
            .issuer_name(self._cert.subject)
            .public_key(public_key)
            .serial_number(x509.random_serial_number())
            .not_valid_before(not_before)
            .not_valid_after(not_after)
            .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
            .add_extension(
                x509.KeyUsage(
                    digital_signature=True,
                    content_commitment=False,
                    key_encipherment=is_rsa,
                    data_encipherment=False,
                    key_agreement=False,
                    key_cert_sign=False,
                    crl_sign=False,
                    encipher_only=False,
                    decipher_only=False,
                ),
                critical=True,
            )
            .add_extension(
                x509.ExtendedKeyUsage([ExtendedKeyUsageOID.CLIENT_AUTH]), critical=False
            )
            .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(self._cert.public_key()),
                critical=False,
            )
            .add_extension(san, critical=False)
        )
        return builder.sign(self._key, hashes.SHA256())

    def verify_device_certificate(self, cert: x509.Certificate) -> None:
        _verify_signed_by(cert, self._cert)
        constraints = _check_extension(
            cert, ExtensionOID.BASIC_CONSTRAINTS, "basicConstraints"
        )
        if constraints.ca:
            raise ValueError("device certificate must not be a CA")
        usage = _check_extension(cert, ExtensionOID.EXTENDED_KEY_USAGE, "extendedKeyUsage")
        if ExtendedKeyUsageOID.CLIENT_AUTH not in usage:
            raise ValueError("device certificate missing clientAuth EKU")
        now = utcnow()
        if now < cert_not_before(cert) or now > cert_not_after(cert):
            raise ValueError("certificate outside validity window")

    def build_crl(self, revocations: list[tuple[int, datetime]]) -> str:
        now = utcnow()
        builder = (
            x509.CertificateRevocationListBuilder()
            .issuer_name(self._cert.subject)
            .last_update(now)
            .next_update(now + timedelta(days=7))
            .add_extension(x509.CRLNumber(int(now.timestamp())), critical=False)
            .add_extension(
                x509.AuthorityKeyIdentifier.from_issuer_public_key(self._cert.public_key()),
                critical=False,
            )
        )
        for serial, revoked_at in revocations:
            revoked = (
                x509.RevokedCertificateBuilder()
                .serial_number(serial)
                .revocation_date(min(_aware(revoked_at), now))
                .build()
            )
            builder = builder.add_revoked_certificate(revoked)
        crl = builder.sign(private_key=self._key, algorithm=hashes.SHA256())
        return crl.public_bytes(serialization.Encoding.PEM).decode("ascii")


def ensure_ca_files(cert_file: str, key_file: str) -> CertificateAuthority:
    """本地/演示环境生成自签 CA；生产环境应由 KMS/Vault 注入。"""
    cert_path = Path(cert_file)
    key_path = Path(key_file)
    if cert_path.exists() and key_path.exists():
        return CertificateAuthority(
            cert_path.read_text(encoding="utf-8"), key_path.read_text(encoding="utf-8")
        )
    if cert_path.exists() != key_path.exists():
        raise AppError(
            ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
            "设备 CA 证书与私钥文件不完整",
            details={"certFile": cert_file, "keyFile": key_file},
        )
    cert_path.parent.mkdir(parents=True, exist_ok=True)
    key_path.parent.mkdir(parents=True, exist_ok=True)
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=3072)
    subject = x509.Name(
        [
            x509.NameAttribute(NameOID.COMMON_NAME, "IOV-SDK Device CA"),
            x509.NameAttribute(NameOID.ORGANIZATION_NAME, "IOV-SDK"),
        ]
    )
    now = utcnow()
    cert = (
        x509.CertificateBuilder()
        .subject_name(subject)
        .issuer_name(subject)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=3650))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(
            x509.KeyUsage(
                digital_signature=True,
                content_commitment=False,
                key_encipherment=False,
                data_encipherment=False,
                key_agreement=False,
                key_cert_sign=True,
                crl_sign=True,
                encipher_only=False,
                decipher_only=False,
            ),
            critical=True,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(private_key.public_key()), critical=False
        )
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(private_key.public_key()),
            critical=False,
        )
        .sign(private_key, hashes.SHA256())
    )
    key_bytes = private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    )
    cert_bytes = cert.public_bytes(serialization.Encoding.PEM)
    key_path.write_bytes(key_bytes)
    os.chmod(key_path, 0o600)
    cert_path.write_bytes(cert_bytes)
    return CertificateAuthority(cert_bytes.decode("ascii"), key_bytes.decode("ascii"))


class DeviceCertificateService:
    def __init__(
        self,
        ca: CertificateAuthority,
        cert_repo: DeviceCertificateRepository,
        registry_repo: DeviceRegistryRepository,
        audit: AuditRepository,
        redis: RedisStore,
        settings: Settings,
    ) -> None:
        self._ca = ca
        self._repo = cert_repo
        self._registry = registry_repo
        self._audit = audit
        self._redis = redis
        self._settings = settings

    async def issue(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        csr_pem: str | None,
        key_type: str,
        validity_days: int | None,
        actor: str,
    ) -> tuple[dict[str, Any], str | None]:
        await self._require_device(tenant_id, device_id)
        active = await self._repo.get_active_for_device(tenant_id, device_id)
        if active is not None:
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已有生效证书，请使用轮换接口",
                details={"deviceId": str(device_id), "certId": str(active["cert_id"])},
            )
        cert, private_pem, validity = self._build(
            tenant_id,
            device_id,
            csr_pem=csr_pem,
            key_type=key_type,
            validity_days=validity_days,
        )
        row = await self._repo.create(
            tenant_id,
            device_id,
            cert_id=uuid7(),
            serial_number=str(cert.serial_number),
            fingerprint_sha256=cert_fingerprint(cert),
            subject_cn=f"device:{device_id}",
            cert_pem=cert.public_bytes(serialization.Encoding.PEM).decode("ascii"),
            not_before=cert_not_before(cert),
            not_after=cert_not_after(cert),
            status="ACTIVE",
        )
        await self._repo.set_identity_cert(
            tenant_id,
            device_id,
            fingerprint_sha256=row["fingerprint_sha256"],
            serial_number=row["serial_number"],
            not_after=row["not_after"],
            rotated=False,
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.certificate.issue",
            target=f"device/{device_id}/certificate/{row['cert_id']}",
            result="SUCCESS",
            security_critical=True,
            after={
                "serialNumber": row["serial_number"],
                "fingerprintSha256": row["fingerprint_sha256"],
                "validityDays": validity,
                "keyDelivered": private_pem is not None,
            },
        )
        return row, private_pem

    async def rotate(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        csr_pem: str | None,
        key_type: str,
        validity_days: int | None,
        actor: str,
    ) -> tuple[dict[str, Any], str | None, dict[str, Any]]:
        await self._require_device(tenant_id, device_id)
        active = await self._repo.get_active_for_device(tenant_id, device_id)
        if active is None:
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备没有可轮换的生效证书",
                details={"deviceId": str(device_id)},
            )
        cert, private_pem, validity = self._build(
            tenant_id,
            device_id,
            csr_pem=csr_pem,
            key_type=key_type,
            validity_days=validity_days,
        )
        row = await self._repo.create(
            tenant_id,
            device_id,
            cert_id=uuid7(),
            serial_number=str(cert.serial_number),
            fingerprint_sha256=cert_fingerprint(cert),
            subject_cn=f"device:{device_id}",
            cert_pem=cert.public_bytes(serialization.Encoding.PEM).decode("ascii"),
            not_before=cert_not_before(cert),
            not_after=cert_not_after(cert),
            status="ACTIVE",
        )
        overlap_h = max(int(self._settings.cert_rotation_overlap_h), 0)
        retained_until = min(
            _aware(active["not_after"]), utcnow() + timedelta(hours=overlap_h)
        )
        rotated_old = await self._repo.mark_rotating(
            tenant_id,
            active["cert_id"],
            retained_until=retained_until,
            replaced_by=row["cert_id"],
        )
        await self._repo.set_identity_cert(
            tenant_id,
            device_id,
            fingerprint_sha256=row["fingerprint_sha256"],
            serial_number=row["serial_number"],
            not_after=row["not_after"],
            rotated=True,
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.certificate.rotate",
            target=f"device/{device_id}/certificate/{row['cert_id']}",
            result="SUCCESS",
            security_critical=True,
            before={
                "certId": str(active["cert_id"]),
                "serialNumber": active["serial_number"],
            },
            after={
                "certId": str(row["cert_id"]),
                "serialNumber": row["serial_number"],
                "retainedUntil": retained_until.isoformat(),
                "validityDays": validity,
                "keyDelivered": private_pem is not None,
            },
        )
        return row, private_pem, rotated_old or active

    async def revoke(
        self,
        tenant_id: UUID,
        device_id: UUID,
        cert_id: UUID,
        *,
        reason: str,
        actor: str,
    ) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, device_id, cert_id)
        if row is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "证书不存在",
                details={"deviceId": str(device_id), "certId": str(cert_id)},
            )
        if row["status"] == "REVOKED":
            await self._push_deny(row)
            return row
        updated = await self._repo.revoke(tenant_id, cert_id, reason=reason)
        assert updated is not None
        await self._push_deny(updated)
        await self._repo.mark_identity_revoked(
            tenant_id, device_id, fingerprint_sha256=updated["fingerprint_sha256"]
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="device.certificate.revoke",
            target=f"device/{device_id}/certificate/{cert_id}",
            result="SUCCESS",
            security_critical=True,
            before={"status": row["status"], "serialNumber": row["serial_number"]},
            after={"status": "REVOKED", "reason": reason},
        )
        return updated

    async def get(
        self, tenant_id: UUID, device_id: UUID, cert_id: UUID
    ) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, device_id, cert_id)
        if row is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND,
                "证书不存在",
                details={"deviceId": str(device_id), "certId": str(cert_id)},
            )
        return row

    async def list(
        self, tenant_id: UUID, device_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        await self._require_device(tenant_id, device_id)
        return await self._repo.list_for_device(tenant_id, device_id, cursor, limit)

    def ca_info(self) -> dict[str, Any]:
        return self._ca.describe()

    def chain_pem(self) -> str:
        return self._ca.pem

    async def crl_pem(self) -> str:
        revocations = await self._repo.revoked_serials()
        pem = self._ca.build_crl(revocations)
        await self._redis.set_str("auth:crl:updated_at", str(int(time.time())))
        return pem

    async def _push_deny(self, row: dict[str, Any]) -> None:
        await self._redis.add_denied(
            row["fingerprint_sha256"], self._settings.device_cert_deny_ttl_s
        )
        # deny list 推送即视为 CRL 视图已刷新，保证吊销 ≤30 s 生效。
        await self._redis.set_str("auth:crl:updated_at", str(int(time.time())))

    async def _require_device(self, tenant_id: UUID, device_id: UUID) -> dict[str, Any]:
        device = await self._registry.get_device(tenant_id, device_id)
        if device is None:
            raise AppError(ErrorCode.DEV_NOT_FOUND, details={"deviceId": str(device_id)})
        if device.get("status") == "RETIRED":
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已退役，禁止签发证书",
                details={"deviceId": str(device_id), "status": "RETIRED"},
            )
        return device

    def _build(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        csr_pem: str | None,
        key_type: str,
        validity_days: int | None,
    ) -> tuple[x509.Certificate, str | None, int]:
        days = validity_days or self._settings.device_cert_default_validity_days
        if days < 1 or days > self._settings.device_cert_max_validity_days:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "validityDays 超出允许范围",
                details={
                    "validityDays": days,
                    "max": self._settings.device_cert_max_validity_days,
                },
            )
        private_pem: str | None = None
        if csr_pem:
            try:
                csr = x509.load_pem_x509_csr(csr_pem.encode("utf-8"))
            except (ValueError, TypeError) as exc:
                raise AppError(
                    ErrorCode.INVALID_ARGUMENT, "CSR PEM 非法", details={"field": "csrPem"}
                ) from exc
            if not csr.is_signature_valid:
                raise AppError(
                    ErrorCode.INVALID_ARGUMENT,
                    "CSR 签名校验失败",
                    details={"field": "csrPem"},
                )
            public_key = csr.public_key()
        else:
            public_key, private_pem = self._ca.generate_keypair(key_type)
        cert = self._ca.sign(
            public_key,
            tenant_id=tenant_id,
            device_id=device_id,
            validity_days=days,
        )
        return cert, private_pem, days
