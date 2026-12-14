"""AK/SK 凭证签发、生命周期管理与签名校验。

SK 以 AES-GCM 加密后存入 ``api_credential.secret_hash``（列名沿用 DDL）；
签名串：``METHOD\\nPATH\\nTIMESTAMP\\nNONCE\\nSHA256(body)``，HMAC-SHA256。
时钟偏移 ≤300 s；nonce 经 Redis 做 5 min 重放保护。

凭证生命周期：
- 创建：SK 仅在创建响应中返回一次；
- 停用/启用：``disabled_at`` 控制临时不可用；
- 吊销：``revoked_at`` 终态；
- 轮换：签发新 AK/SK，旧凭证保留到 ``expires_at``（宽限期），到期自动失效；
- 到期：``expires_at`` 非空且已过期时验签拒绝。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import ApiCredentialRepository, AuditRepository
from iov_sdk.kernel import Principal
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings

_MAX_SKEW_S = 300


def _aware(value: datetime) -> datetime:
    return value if value.tzinfo is not None else value.replace(tzinfo=UTC)


def credential_status(row: dict[str, Any], now: datetime | None = None) -> str:
    """派生凭证状态；DB 只持久化时间字段，避免状态与时间不一致。"""
    now = now or datetime.now(UTC)
    if row.get("revoked_at") is not None:
        return "REVOKED"
    if row.get("disabled_at") is not None:
        return "DISABLED"
    expires_at = row.get("expires_at")
    if expires_at is not None and _aware(expires_at) <= now:
        return "EXPIRED"
    if row.get("rotated_at") is not None:
        return "ROTATING"
    return "ACTIVE"


class CredentialService:
    def __init__(
        self,
        repo: ApiCredentialRepository,
        redis: RedisStore,
        settings: Settings,
        audit: AuditRepository,
    ) -> None:
        self._repo = repo
        self._redis = redis
        self._settings = settings
        self._audit = audit
        key_seed = (settings.audit_hmac_key or settings.jwt_hs256_secret or "").encode("utf-8")
        if not key_seed:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "AK/SK 加密密钥未配置",
                details={"dependency": "credential_key"},
            )
        self._aead = AESGCM(hashlib.sha256(key_seed).digest())

    def _encrypt(self, secret: str) -> str:
        nonce = os.urandom(12)
        ciphertext = self._aead.encrypt(nonce, secret.encode("utf-8"), b"iov-aksk")
        return base64.b64encode(nonce + ciphertext).decode("ascii")

    def _decrypt(self, payload: str) -> str:
        raw = base64.b64decode(payload)
        return self._aead.decrypt(raw[:12], raw[12:], b"iov-aksk").decode("utf-8")

    def _expiry(self, expires_in_days: int | None) -> datetime:
        days = (
            self._settings.credential_default_expiry_days
            if expires_in_days is None
            else expires_in_days
        )
        maximum = self._settings.credential_max_expiry_days
        if days < 1 or days > maximum:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "expiresInDays 超出允许范围",
                details={"expiresInDays": days, "max": maximum},
            )
        return datetime.now(UTC) + timedelta(days=days)

    async def issue(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        roles: list[str],
        scopes: list[str],
        description: str | None = None,
        expires_in_days: int | None = None,
        operator: str | None = None,
    ) -> dict[str, Any]:
        access_key = "AK" + secrets.token_hex(10).upper()
        secret = secrets.token_urlsafe(32)
        row = await self._repo.create(
            access_key,
            tenant_id,
            actor,
            self._encrypt(secret),
            roles,
            scopes,
            description=description,
            expires_at=self._expiry(expires_in_days),
        )
        await self._record_audit(
            tenant_id,
            actor=operator or actor,
            action="credential.issue",
            access_key=access_key,
            after=self._audit_view(row),
        )
        return {
            "accessKey": access_key,
            "secretKey": secret,
            "tenantId": str(tenant_id),
            "credential": row,
        }

    async def list_credentials(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_for_tenant(tenant_id, cursor, limit)

    async def get_credential(self, tenant_id: UUID, access_key: str) -> dict[str, Any]:
        return await self._require(tenant_id, access_key)

    async def revoke(self, tenant_id: UUID, access_key: str, *, actor: str) -> dict[str, Any]:
        row = await self._require(tenant_id, access_key)
        if row.get("revoked_at") is not None:
            return row
        updated = await self._repo.revoke(tenant_id, access_key)
        if updated is None:
            updated = await self._require(tenant_id, access_key)
        await self._record_audit(
            tenant_id,
            actor=actor,
            action="credential.revoke",
            access_key=access_key,
            before={"status": credential_status(row)},
            after=self._audit_view(updated),
        )
        return updated

    async def set_enabled(
        self, tenant_id: UUID, access_key: str, *, enabled: bool, actor: str
    ) -> dict[str, Any]:
        row = await self._require(tenant_id, access_key)
        if row.get("revoked_at") is not None:
            raise AppError(
                ErrorCode.CREDENTIAL_INVALID_STATE,
                "已吊销的凭证不能启用或停用",
                details={"accessKey": access_key, "status": "REVOKED"},
            )
        if enabled and credential_status(row) == "EXPIRED":
            raise AppError(
                ErrorCode.CREDENTIAL_INVALID_STATE,
                "已过期的凭证不能启用",
                details={"accessKey": access_key, "status": "EXPIRED"},
            )
        if enabled and row.get("disabled_at") is None:
            return row
        if not enabled and row.get("disabled_at") is not None:
            return row
        updated = await self._repo.set_disabled(
            tenant_id, access_key, disabled=not enabled
        )
        if updated is None:
            updated = await self._require(tenant_id, access_key)
        await self._record_audit(
            tenant_id,
            actor=actor,
            action="credential.enable" if enabled else "credential.disable",
            access_key=access_key,
            before={"status": credential_status(row)},
            after=self._audit_view(updated),
        )
        return updated

    async def rotate(
        self,
        tenant_id: UUID,
        access_key: str,
        *,
        actor: str,
        description: str | None = None,
        expires_in_days: int | None = None,
    ) -> tuple[dict[str, Any], dict[str, Any]]:
        row = await self._require(tenant_id, access_key)
        status = credential_status(row)
        if status != "ACTIVE":
            raise AppError(
                ErrorCode.CREDENTIAL_INVALID_STATE,
                "仅生效中的凭证可以轮换",
                details={"accessKey": access_key, "status": status},
            )
        issued = await self.issue(
            tenant_id,
            actor=row["actor"],
            roles=list(row.get("roles") or []),
            scopes=list(row.get("scopes") or []),
            description=description if description is not None else row.get("description"),
            expires_in_days=expires_in_days,
            operator=actor,
        )
        grace_s = max(int(self._settings.credential_rotation_grace_s), 0)
        grace_until = datetime.now(UTC) + timedelta(seconds=grace_s)
        old_expires = row.get("expires_at")
        retained_until = (
            min(_aware(old_expires), grace_until) if old_expires is not None else grace_until
        )
        previous = await self._repo.mark_rotated(
            tenant_id,
            access_key,
            expires_at=retained_until,
            replaced_by=issued["accessKey"],
        )
        if previous is None:
            previous = await self._require(tenant_id, access_key)
        await self._record_audit(
            tenant_id,
            actor=actor,
            action="credential.rotate",
            access_key=access_key,
            before=self._audit_view(row),
            after={
                "accessKey": issued["accessKey"],
                "status": credential_status(issued["credential"]),
                "replacedBy": issued["accessKey"],
                "retainedUntil": retained_until.isoformat(),
            },
        )
        return issued, previous

    async def verify(
        self,
        *,
        access_key: str,
        signature: str,
        method: str,
        path: str,
        timestamp: str,
        nonce: str,
        body: bytes,
    ) -> Principal:
        credential = await self._repo.get(access_key)
        if credential is None or credential.get("revoked_at") is not None:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "AK 无效或已吊销")
        if credential.get("disabled_at") is not None:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "AK 已停用")
        expires_at = credential.get("expires_at")
        if expires_at is not None and _aware(expires_at) <= datetime.now(UTC):
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "AK 已过期")
        try:
            ts = int(timestamp)
        except ValueError as exc:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "签名时间戳非法") from exc
        if abs(time.time() - ts) > _MAX_SKEW_S:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "签名已过期")
        try:
            secret = self._decrypt(credential["secret_hash"])
        except Exception as exc:  # noqa: BLE001 - 解密失败视为凭证损坏
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "凭证不可用") from exc
        body_digest = hashlib.sha256(body).hexdigest()
        canonical = f"{method.upper()}\n{path}\n{timestamp}\n{nonce}\n{body_digest}"
        expected = hmac.new(secret.encode("utf-8"), canonical.encode("utf-8"), hashlib.sha256).hexdigest()
        if not hmac.compare_digest(expected, signature):
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "签名不匹配")
        replay_key = f"auth:nonce:{access_key}:{nonce}"
        try:
            added = await self._redis.client.set(replay_key, "1", ex=_MAX_SKEW_S, nx=True)
        except Exception as exc:  # noqa: BLE001
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "重放保护不可用") from exc
        if not added:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "重放请求被拒绝")
        return Principal(
            subject=credential["actor"],
            tenant_id=str(credential["tenant_id"]),
            roles=frozenset(credential.get("roles") or []),
            scopes=frozenset(credential.get("scopes") or []),
            auth_method="aksk",
        )

    async def _require(self, tenant_id: UUID, access_key: str) -> dict[str, Any]:
        row = await self._repo.get_for_tenant(tenant_id, access_key)
        if row is None:
            raise AppError(
                ErrorCode.CREDENTIAL_NOT_FOUND,
                "凭证不存在",
                details={"accessKey": access_key},
            )
        return row

    def _audit_view(self, row: dict[str, Any]) -> dict[str, Any]:
        expires_at = row.get("expires_at")
        return {
            "accessKey": row["access_key"],
            "actor": row["actor"],
            "description": row.get("description"),
            "roles": list(row.get("roles") or []),
            "scopes": list(row.get("scopes") or []),
            "status": credential_status(row),
            "expiresAt": _aware(expires_at).isoformat() if expires_at else None,
        }

    async def _record_audit(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        action: str,
        access_key: str,
        before: dict[str, Any] | None = None,
        after: dict[str, Any] | None = None,
    ) -> None:
        await self._audit.append(
            tenant_id,
            actor=actor,
            action=action,
            target=f"credential/{access_key}",
            result="SUCCESS",
            security_critical=True,
            before=before,
            after=after,
        )
