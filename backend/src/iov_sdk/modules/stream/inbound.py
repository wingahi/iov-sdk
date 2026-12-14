"""北向入站 Webhook：业务系统反向推送的通知接收（《05》§1.11）。

平台为每个回调配置保存独立 HMAC 密钥，入站请求必须携带：

- ``X-IOV-Timestamp``：Unix 秒时间戳，按配置时间窗校验；
- ``X-IOV-Nonce``：随机串，Redis 短窗口防重放；
- ``X-IOV-Signature``：``HMAC-SHA256(secret, canonical)`` 的十六进制；
- ``X-IOV-Idempotency-Key``：幂等键（也可放在报文 ``idempotencyKey``）。

签名串：``METHOD\\nPATH\\nTIMESTAMP\\nNONCE\\nSHA256(body)``。
投递结果按 ``(tenant_id, webhook_id, idempotency_key)`` 持久化：
重复投递返回同一结果且不重复入库，同键不同报文返回幂等冲突。
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import ipaddress
import os
import time
from datetime import datetime
from typing import Any
from uuid import UUID

from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from iov_sdk.contracts.runtime import InboundWebhookEvent
from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import AuditRepository, InboundWebhookRepository
from iov_sdk.kernel import iso, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.settings import Settings

_INBOUND_PATH = "/v1/inbound-webhooks/{webhook_id}/events"
_MAX_IDEMPOTENCY_KEY = 200
_MAX_NONCE = 128


def inbound_endpoint(webhook_id: UUID) -> str:
    return _INBOUND_PATH.format(webhook_id=webhook_id)


class InboundWebhookService:
    def __init__(
        self,
        repo: InboundWebhookRepository,
        redis: RedisStore,
        audit: AuditRepository,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._redis = redis
        self._audit = audit
        self._settings = settings
        key_seed = (settings.audit_hmac_key or settings.jwt_hs256_secret or "").encode("utf-8")
        if not key_seed:
            raise AppError(
                ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
                "入站 Webhook 密钥加密所需主密钥未配置",
                details={"dependency": "inbound_webhook_key"},
            )
        self._aead = AESGCM(hashlib.sha256(key_seed).digest())

    # ------------------------------------------------------------- configs
    async def create(
        self,
        tenant_id: UUID,
        *,
        name: str,
        description: str,
        secret: str,
        clock_skew_s: int,
        actor: str,
    ) -> dict[str, Any]:
        row = await self._repo.create(
            tenant_id,
            name=name,
            description=description,
            secret_cipher=self._encrypt(secret),
            clock_skew_s=clock_skew_s,
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="inbound_webhook.create",
            target=f"inbound_webhook/{row['webhook_id']}",
            result="SUCCESS",
            security_critical=True,
            after={"name": name, "clockSkewS": clock_skew_s},
        )
        return row

    async def list(self, tenant_id: UUID) -> list[dict[str, Any]]:
        return await self._repo.list_for_tenant(tenant_id)

    async def get(self, tenant_id: UUID, webhook_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, webhook_id)
        if row is None:
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_NOT_FOUND,
                "回调配置不存在",
                details={"webhookId": str(webhook_id)},
            )
        return row

    async def set_status(
        self, tenant_id: UUID, webhook_id: UUID, status: str, *, actor: str
    ) -> dict[str, Any]:
        row = await self._repo.set_status(tenant_id, webhook_id, status)
        if row is None:
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_NOT_FOUND,
                "回调配置不存在",
                details={"webhookId": str(webhook_id)},
            )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="inbound_webhook.update",
            target=f"inbound_webhook/{webhook_id}",
            result="SUCCESS",
            security_critical=False,
            after={"status": status},
        )
        return row

    async def delete(self, tenant_id: UUID, webhook_id: UUID, *, actor: str) -> None:
        removed = await self._repo.delete(tenant_id, webhook_id)
        if not removed:
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_NOT_FOUND,
                "回调配置不存在",
                details={"webhookId": str(webhook_id)},
            )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="inbound_webhook.delete",
            target=f"inbound_webhook/{webhook_id}",
            result="SUCCESS",
            security_critical=True,
        )

    # --------------------------------------------------------------- intake
    async def receive(
        self,
        webhook_id: UUID,
        *,
        method: str,
        path: str,
        timestamp: str,
        nonce: str,
        signature: str,
        idempotency_key_header: str,
        body: bytes,
        source_ip: str = "",
    ) -> tuple[dict[str, Any], bool]:
        if len(body) > self._settings.inbound_webhook_max_body_bytes:
            raise AppError(
                ErrorCode.INBOUND_PAYLOAD_TOO_LARGE,
                "入站报文超过大小上限",
                details={
                    "limit": self._settings.inbound_webhook_max_body_bytes,
                    "actual": len(body),
                },
            )

        config = await self._repo.get_by_id(webhook_id)
        if config is None:
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_NOT_FOUND,
                "回调配置不存在",
                details={"webhookId": str(webhook_id)},
            )
        if config.get("status") != "ACTIVE":
            raise AppError(
                ErrorCode.INBOUND_WEBHOOK_DISABLED,
                "回调配置已停用",
                details={"webhookId": str(webhook_id)},
            )

        skew = int(config.get("clock_skew_s") or self._settings.inbound_webhook_clock_skew_s)
        timestamp = (timestamp or "").strip()
        nonce = (nonce or "").strip()
        signature = (signature or "").strip()
        if not timestamp or not nonce or not signature:
            raise AppError(
                ErrorCode.INBOUND_SIGNATURE_INVALID,
                "缺少入站签名头",
                details={"headers": ["X-IOV-Timestamp", "X-IOV-Nonce", "X-IOV-Signature"]},
            )
        if len(nonce) > _MAX_NONCE:
            raise AppError(
                ErrorCode.INBOUND_SIGNATURE_INVALID,
                "nonce 超长",
                details={"limit": _MAX_NONCE},
            )
        try:
            sent_at = int(timestamp)
        except ValueError as exc:
            raise AppError(
                ErrorCode.INBOUND_TIMESTAMP_INVALID,
                "时间戳非法",
                details={"timestamp": timestamp},
            ) from exc
        if abs(time.time() - sent_at) > skew:
            raise AppError(
                ErrorCode.INBOUND_TIMESTAMP_INVALID,
                "请求时间戳超出允许窗口",
                details={"clockSkewS": skew},
            )

        body_digest = hashlib.sha256(body).hexdigest()
        canonical = f"{method.upper()}\n{path}\n{timestamp}\n{nonce}\n{body_digest}"
        expected = hmac.new(
            self._decrypt(config["secret_cipher"]).encode("utf-8"),
            canonical.encode("utf-8"),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(expected, signature):
            raise AppError(
                ErrorCode.INBOUND_SIGNATURE_INVALID,
                "签名不匹配",
                details={"webhookId": str(webhook_id)},
            )

        try:
            event = InboundWebhookEvent.model_validate_json(body)
        except ValidationError as exc:
            raise AppError(
                ErrorCode.INBOUND_PAYLOAD_INVALID,
                "入站报文不合法",
                details={"errors": jsonable_encoder(exc.errors(include_url=False))},
            ) from exc
        except ValueError as exc:
            raise AppError(
                ErrorCode.INBOUND_PAYLOAD_INVALID,
                "入站报文不是合法 JSON",
                details={"error": str(exc)},
            ) from exc

        idempotency_key = (idempotency_key_header or event.idempotency_key or "").strip()
        if not idempotency_key:
            raise AppError(
                ErrorCode.INBOUND_IDEMPOTENCY_KEY_REQUIRED,
                "必须提供幂等键",
                details={"header": "X-IOV-Idempotency-Key", "body": "idempotencyKey"},
            )
        if len(idempotency_key) > _MAX_IDEMPOTENCY_KEY:
            raise AppError(
                ErrorCode.INBOUND_IDEMPOTENCY_KEY_REQUIRED,
                "幂等键超长",
                details={"limit": _MAX_IDEMPOTENCY_KEY},
            )

        tenant_id = UUID(str(config["tenant_id"]))
        existing = await self._repo.find_delivery(tenant_id, webhook_id, idempotency_key)
        if existing is not None:
            if existing.get("request_digest") != body_digest:
                raise AppError(
                    ErrorCode.INBOUND_IDEMPOTENCY_CONFLICT,
                    "同一幂等键被不同报文重复使用",
                    details={
                        "webhookId": str(webhook_id),
                        "idempotencyKey": idempotency_key,
                    },
                )
            self._mark_duplicate(existing)
            return existing, True

        ttl = max(skew, int(self._settings.inbound_webhook_nonce_ttl_s))
        first_seen = await self._redis.set_nx(
            f"inbound:nonce:{webhook_id}:{nonce}", "1", ttl_s=max(1, ttl)
        )
        if not first_seen:
            raise AppError(
                ErrorCode.INBOUND_REPLAY_DETECTED,
                "nonce 已在时间窗内使用",
                details={"webhookId": str(webhook_id)},
            )

        received_at = utcnow()
        result = {
            "status": "ACCEPTED",
            "eventType": event.event_type,
            "receivedAt": iso(received_at),
        }
        row, created = await self._repo.create_delivery(
            tenant_id,
            webhook_id=webhook_id,
            idempotency_key=idempotency_key,
            request_digest=body_digest,
            event_type=event.event_type,
            payload=jsonable(event.model_dump(by_alias=True)),
            result=result,
            nonce=nonce,
            source_ip=source_ip,
        )
        if not created:
            if row.get("request_digest") != body_digest:
                raise AppError(
                    ErrorCode.INBOUND_IDEMPOTENCY_CONFLICT,
                    "同一幂等键被不同报文重复使用",
                    details={
                        "webhookId": str(webhook_id),
                        "idempotencyKey": idempotency_key,
                    },
                )
            self._mark_duplicate(row)
            return row, True

        await self._repo.touch_received(webhook_id)
        await self._audit.append(
            tenant_id,
            actor=f"inbound_webhook:{webhook_id}",
            action="inbound_webhook.received",
            target=f"inbound_webhook_delivery/{row['delivery_id']}",
            result="SUCCESS",
            security_critical=False,
            after={
                "eventType": event.event_type,
                "idempotencyKey": idempotency_key,
                "sourceIp": source_ip,
            },
        )
        return row, False

    # ------------------------------------------------------------ deliveries
    async def list_deliveries(
        self,
        tenant_id: UUID,
        webhook_id: UUID,
        *,
        cursor: str | None,
        limit: int | None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        await self.get(tenant_id, webhook_id)
        return await self._repo.list_deliveries(tenant_id, webhook_id, cursor, limit)

    async def get_delivery(
        self, tenant_id: UUID, webhook_id: UUID, delivery_id: UUID
    ) -> dict[str, Any]:
        await self.get(tenant_id, webhook_id)
        row = await self._repo.get_delivery(tenant_id, webhook_id, delivery_id)
        if row is None:
            raise AppError(
                ErrorCode.INBOUND_DELIVERY_NOT_FOUND,
                "投递结果不存在",
                details={"webhookId": str(webhook_id), "deliveryId": str(delivery_id)},
            )
        return row

    # --------------------------------------------------------------- crypto
    def _encrypt(self, secret: str) -> str:
        nonce = os.urandom(12)
        ciphertext = self._aead.encrypt(nonce, secret.encode("utf-8"), b"iov-inbound")
        return base64.b64encode(nonce + ciphertext).decode("ascii")

    def _decrypt(self, payload: str) -> str:
        raw = base64.b64decode(payload)
        return self._aead.decrypt(raw[:12], raw[12:], b"iov-inbound").decode("utf-8")

    @staticmethod
    def _mark_duplicate(row: dict[str, Any]) -> None:
        row["duplicate"] = True


def jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: jsonable(item) for key, item in value.items()}
    if isinstance(value, list):
        return [jsonable(item) for item in value]
    if isinstance(value, (datetime, UUID)):
        return iso(value) if isinstance(value, datetime) else str(value)
    return value


def client_ip(host: str | None) -> str:
    if not host:
        return ""
    try:
        return str(ipaddress.ip_address(host))
    except ValueError:
        return host[:128]
