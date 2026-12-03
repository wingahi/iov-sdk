"""AK/SK 凭证签发与签名校验。

SK 以 AES-GCM 加密后存入 ``api_credential.secret_hash``（列名沿用 DDL）；
签名串：``METHOD\\nPATH\\nTIMESTAMP\\nNONCE\\nSHA256(body)``，HMAC-SHA256。
时钟偏移 ≤300 s；nonce 经 Redis 做 5 min 重放保护。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import os
import secrets
import time
from typing import Any
from uuid import UUID

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import ApiCredentialRepository
from iov_sdk.kernel import Principal
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings

_MAX_SKEW_S = 300


class CredentialService:
    def __init__(
        self, repo: ApiCredentialRepository, redis: RedisStore, settings: Settings
    ) -> None:
        self._repo = repo
        self._redis = redis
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

    async def issue(
        self,
        tenant_id: UUID,
        *,
        actor: str,
        roles: list[str],
        scopes: list[str],
    ) -> dict[str, Any]:
        access_key = "AK" + secrets.token_hex(10).upper()
        secret = secrets.token_urlsafe(32)
        await self._repo.create(
            access_key,
            tenant_id,
            actor,
            self._encrypt(secret),
            roles,
            scopes,
        )
        return {"accessKey": access_key, "secretKey": secret, "tenantId": str(tenant_id)}

    async def revoke(self, access_key: str) -> None:
        await self._repo.revoke(access_key)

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
