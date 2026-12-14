"""北向请求鉴权：REST、WebSocket、SSE 与 gRPC 共用的 JWT / AK/SK 解析。

REST 从请求头取凭据；浏览器 WebSocket/EventSource 无法自定义请求头，因此
实时通道额外支持把同一组凭据放在 query/metadata 中：
``token``（JWT）或 ``accessKey``/``signature``/``timestamp``/``nonce``（AK/SK）。
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any, Mapping
from uuid import UUID

from iov_sdk.kernel import Principal, actor_ctx, tenant_id_ctx
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings


@dataclass(frozen=True)
class ChannelCredentials:
    """从请求头/query/metadata 抽取出的原始凭据。"""

    authorization: str = ""
    access_key: str = ""
    signature: str = ""
    timestamp: str = ""
    nonce: str = ""


def _first(values: Mapping[str, Any], *names: str) -> str:
    for name in names:
        value = values.get(name)
        if value is not None and str(value).strip():
            return str(value).strip()
    return ""


def credentials_from(
    headers: Mapping[str, Any], query: Mapping[str, Any] | None = None
) -> ChannelCredentials:
    """优先请求头，其次 query/metadata；header 名大小写不敏感由调用方保证。"""
    query = query or {}
    authorization = _first(headers, "authorization") or _first(
        query, "token", "access_token", "accessToken"
    )
    if authorization and not authorization.lower().startswith("bearer "):
        authorization = f"Bearer {authorization}"
    return ChannelCredentials(
        authorization=authorization,
        access_key=_first(headers, "x-access-key", "accessKey")
        or _first(query, "accessKey", "x-access-key"),
        signature=_first(headers, "x-signature", "signature")
        or _first(query, "signature", "x-signature"),
        timestamp=_first(headers, "x-timestamp", "timestamp")
        or _first(query, "timestamp", "x-timestamp"),
        nonce=_first(headers, "x-nonce", "nonce") or _first(query, "nonce", "x-nonce"),
    )


class RequestAuthenticator:
    """解析 JWT 或 AK/SK，校验租户状态与 QPS 配额。"""

    def __init__(
        self,
        tokens: Any,
        credentials: Any,
        tenants: Any,
        redis: Any,
        settings: Settings,
    ) -> None:
        self._tokens = tokens
        self._credentials = credentials
        self._tenants = tenants
        self._redis = redis
        self._settings = settings

    async def authenticate(
        self,
        creds: ChannelCredentials,
        *,
        method: str,
        path: str,
        body: bytes = b"",
        enforce_quota: bool = True,
    ) -> Principal:
        if creds.authorization.lower().startswith("bearer "):
            principal = await self._tokens.verify(creds.authorization[7:].strip())
        elif creds.access_key:
            principal = await self._credentials.verify(
                access_key=creds.access_key,
                signature=creds.signature,
                method=method,
                path=path,
                timestamp=creds.timestamp,
                nonce=creds.nonce,
                body=body,
            )
        else:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "缺少认证信息")
        try:
            tenant_uuid = UUID(principal.tenant_id)
        except ValueError as exc:
            raise AppError(ErrorCode.AUTH_INVALID_TOKEN, "token tenantId 非法") from exc
        tenant = await self._tenants.assert_active(tenant_uuid)
        if enforce_quota:
            quotas = tenant.get("quotas") or {}
            qps = int(quotas.get("qps", self._settings.default_qps_quota))
            allowed, retry_after = await self._redis.rate_limit(
                f"quota:qps:{principal.tenant_id}:{int(time.time())}", qps, 1
            )
            if not allowed:
                raise AppError(
                    ErrorCode.TENANT_QUOTA_EXCEEDED,
                    "租户 QPS 配额已用尽",
                    details={"qps": qps},
                    headers={"Retry-After": str(retry_after or 1)},
                )
        tenant_id_ctx.set(principal.tenant_id)
        actor_ctx.set(principal.subject)
        return principal
