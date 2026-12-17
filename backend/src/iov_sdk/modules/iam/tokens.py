"""JWT 校验、JWKS/CRL 本地缓存与 fail-closed 策略（《05》§5.3）。

JWKS 缓存 5 min；时钟偏移 60 s；宽限期 15 min 仅用于存量会话；
CRL 陈旧 >1 h 或 deny list 不可达时拒绝新会话（不得用宽限期掩盖吊销失败）。
"""

from __future__ import annotations

import hashlib
import time
from typing import Any

import httpx
import jwt

from iov_sdk.infra.redis import RedisStore
from iov_sdk.kernel import Principal, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings


class TokenVerifier:
    def __init__(self, settings: Settings, redis: RedisStore) -> None:
        self._settings = settings
        self._redis = redis
        self._jwks: dict[str, Any] | None = None
        self._jwks_expiry: float = 0.0

    def _allowed_algorithms(self) -> set[str]:
        return {item.strip().upper() for item in self._settings.jwt_allowed_algorithms.split(",") if item.strip()}

    async def _jwks_keys(self) -> dict[str, Any]:
        now = time.time()
        if self._jwks and now < self._jwks_expiry:
            return self._jwks
        stale = (
            self._settings.jwks_failure_policy == "use_stale"
            and self._jwks is not None
            and now <= self._jwks_expiry + self._settings.jwks_stale_ttl_s
        )
        if not self._settings.jwt_jwks_url:
            if stale:
                return self._jwks or {}
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "JWKS 未配置且本地无可用缓存")
        try:
            async with httpx.AsyncClient(timeout=self._settings.jwks_timeout_s) as client:
                response = await client.get(self._settings.jwt_jwks_url)
                response.raise_for_status()
                keys = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            if stale:
                return self._jwks or {}
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "JWKS 拉取失败") from exc
        if not isinstance(keys, dict) or not isinstance(keys.get("keys"), list):
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "JWKS 响应格式非法")
        self._jwks = keys
        self._jwks_expiry = now + self._settings.jwks_ttl_s
        return keys

    @staticmethod
    def _unverified_header(token: str) -> dict[str, Any]:
        """畸形 token（分段/Base64 非法）必须按 401 处理，不能冒泡为 500。"""
        try:
            return jwt.get_unverified_header(token)
        except jwt.PyJWTError as exc:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 格式非法") from exc

    def _public_key_for(self, token: str, jwks: dict[str, Any], alg: str) -> Any:
        header = self._unverified_header(token)
        kid = header.get("kid")
        for key in jwks.get("keys", []):
            if key.get("alg") and key["alg"] != alg:
                continue
            if kid is None or key.get("kid") == kid:
                try:
                    return jwt.PyJWK(key).key
                except jwt.PyJWTError:
                    continue
        raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "JWKS 中无匹配 kid", details={"kid": kid, "alg": alg})

    async def _select_key(self, token: str) -> tuple[Any, str]:
        """按配置选择验签密钥：hs256 共享密钥 / jwks 公钥集 / auto 兼容旧链路。"""
        header = self._unverified_header(token)
        alg = str(header.get("alg") or "")
        if not alg or alg.upper() not in self._allowed_algorithms():
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "token 签名算法不被允许",
                details={"alg": alg, "allowed": sorted(self._allowed_algorithms())},
            )
        mode = self._settings.jwt_verify_mode
        if mode == "hs256":
            if alg != "HS256":
                raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "HS256 模式下拒绝非对称算法", details={"alg": alg})
            if not self._settings.jwt_hs256_secret:
                raise AppError(ErrorCode.AUTH_CACHE_MISS, "未配置 HS256 密钥")
            return self._settings.jwt_hs256_secret, alg
        if mode == "jwks":
            if alg == "HS256":
                raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "JWKS 模式下拒绝 HS256 算法", details={"alg": alg})
            return self._public_key_for(token, await self._jwks_keys(), alg), alg
        # auto：保持既有 HS256 / 本地 PEM / JWKS 兼容链路
        if alg == "HS256":
            if not self._settings.jwt_hs256_secret:
                raise AppError(ErrorCode.AUTH_CACHE_MISS, "未配置 HS256 密钥")
            return self._settings.jwt_hs256_secret, alg
        if self._settings.jwt_public_key_pem:
            return self._settings.jwt_public_key_pem, alg
        return self._public_key_for(token, await self._jwks_keys(), alg), alg

    async def _assert_dependencies(self) -> None:
        """deny list/CRL 不可用时 fail-closed；仅存量有效会话由调用方宽限。"""
        try:
            crl_age = await self._redis.get_str("auth:crl:updated_at")
        except AppError as exc:
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "deny list/CRL 缓存不可达") from exc
        if crl_age is None:
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "CRL 尚未同步")
        try:
            updated = float(crl_age)
        except ValueError as exc:
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "CRL 时间戳非法") from exc
        if time.time() - updated > self._settings.crl_max_age_s:
            raise AppError(
                ErrorCode.AUTH_CACHE_MISS,
                "CRL 陈旧超过阈值，拒绝新会话",
                details={"ageSeconds": int(time.time() - updated)},
            )

    async def verify(self, token: str, *, allow_grace: bool = False) -> Principal:
        await self._assert_dependencies()
        fingerprint = hashlib.sha256(token.encode("utf-8")).hexdigest()
        try:
            denied = await self._redis.is_denied(fingerprint)
        except AppError as exc:
            raise AppError(ErrorCode.AUTH_CACHE_MISS, "deny list 不可达") from exc
        if denied:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 已被吊销")
        key, alg = await self._select_key(token)
        options = {"verify_aud": bool(self._settings.jwt_audience)}
        try:
            claims = jwt.decode(
                token,
                key=key,
                algorithms=[alg],
                audience=self._settings.jwt_audience or None,
                issuer=self._settings.jwt_issuer or None,
                leeway=self._settings.jwt_clock_skew_s,
                options=options,
            )
        except jwt.ExpiredSignatureError as exc:
            if not allow_grace:
                raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 已过期") from exc
            claims = self._decode_in_grace(token, key, alg)
        except jwt.PyJWTError as exc:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 校验失败") from exc
        return _principal(claims)

    def _decode_in_grace(self, token: str, key: Any, alg: str) -> dict[str, Any]:
        try:
            claims = jwt.decode(
                token,
                key=key,
                algorithms=[alg],
                audience=self._settings.jwt_audience or None,
                issuer=self._settings.jwt_issuer or None,
                options={"verify_exp": False, "verify_aud": bool(self._settings.jwt_audience)},
            )
        except jwt.PyJWTError as exc:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 校验失败") from exc
        exp = int(claims.get("exp", 0))
        if exp and utcnow().timestamp() - exp > self._settings.auth_grace_s:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "超出宽限期")
        return claims

    async def mark_crl_refreshed(self) -> None:
        await self._redis.set_str("auth:crl:updated_at", str(time.time()))

    async def deny(self, token: str, ttl_s: int = 86400) -> None:
        fingerprint = hashlib.sha256(token.encode("utf-8")).hexdigest()
        await self._redis.client.sadd("auth:deny_list", fingerprint)
        await self._redis.client.expire("auth:deny_list", ttl_s)


def _principal(claims: dict[str, Any]) -> Principal:
    tenant_id = claims.get("tenant_id") or claims.get("tenantId")
    if not tenant_id:
        raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token 缺少 tenantId")
    roles = claims.get("roles") or []
    scopes = claims.get("scopes") or []
    if isinstance(roles, str):
        roles = [roles]
    if isinstance(scopes, str):
        scopes = [scopes]
    return Principal(
        subject=str(claims.get("sub", "")),
        tenant_id=str(tenant_id),
        roles=frozenset(roles),
        scopes=frozenset(scopes),
        auth_method="jwt",
        session_id=str(claims.get("sid", "")),
    )
