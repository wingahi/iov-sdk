"""设备直连接入服务：凭据校验、报文归一、幂等、限流与写入 iov.raw。

设备不经边缘代理直接上报时，平台在此完成：
1. 设备密钥/租户身份校验（``device_identity``）；
2. 报文结构与枚举校验，归一为 stream-normalizer 消费的原始信封；
3. ``eventId`` 幂等占位（Redis 短窗口 + ClickHouse 去重令牌）；
4. 单设备固定窗口限流与背压错误；
5. 写 ``iov.raw``，后续映射/落库链路与网关接入完全一致。
"""

from __future__ import annotations

import hashlib
import hmac
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

from iov_sdk.contracts.common import EventType
from iov_sdk.contracts.ingest import IngestMessage
from iov_sdk.infra.redpanda import RAW_TOPIC, RedpandaProducer
from iov_sdk.infra.redis import RedisStore
from iov_sdk.infra.repo import DeviceIngestRepository
from iov_sdk.kernel import iso, utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.tenant_service import TenantService
from iov_sdk.settings import Settings

INGEST_HEARTBEAT_KEY = "ingest:heartbeat"
INGEST_DEDUPE_KEY = "ingest:event"
INGEST_QPS_KEY = "ingest:qps"


@dataclass(frozen=True)
class DevicePrincipal:
    tenant_id: UUID
    device_id: UUID
    device_key: str
    device_type: str
    status: str
    labels: dict[str, str]


@dataclass
class IngestOutcome:
    channel: str
    items: list[tuple[str, str]]

    @property
    def accepted(self) -> int:
        return sum(1 for _, status in self.items if status == "accepted")

    @property
    def duplicates(self) -> int:
        return sum(1 for _, status in self.items if status == "duplicate")


class DeviceIngestService:
    def __init__(
        self,
        repo: DeviceIngestRepository,
        tenants: TenantService,
        redis: RedisStore,
        producer: RedpandaProducer,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._tenants = tenants
        self._redis = redis
        self._producer = producer
        self._settings = settings
        self._stats = {
            "http_accepted": 0,
            "http_duplicates": 0,
            "mqtt_accepted": 0,
            "mqtt_duplicates": 0,
            "mqtt_rejected": 0,
            "rate_limited": 0,
        }

    # ------------------------------------------------------------- identity
    async def authenticate(
        self,
        device_key: str,
        secret: str,
        tenant_id: UUID | None = None,
    ) -> DevicePrincipal:
        rows = await self._repo.resolve_by_key(device_key, tenant_id)
        if len(rows) != 1:
            # 不存在或跨租户歧义都按凭据无效处理，避免设备枚举
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "设备凭据无效",
                details={"reason": "device_unknown" if not rows else "device_ambiguous"},
            )
        row = rows[0]
        auth_type = row.get("auth_type") or ""
        if row.get("revoked_at") is not None or auth_type not in ("SECRET", "CERT"):
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "设备凭据已失效",
                details={"reason": "credential_revoked"},
            )
        if auth_type != "SECRET":
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "该设备使用证书身份，请通过 mTLS 接入",
                details={"reason": "certificate_required"},
            )
        expected = row.get("secret_hash") or ""
        digest = hashlib.sha256(secret.encode("utf-8")).hexdigest()
        if not expected or not hmac.compare_digest(digest, expected):
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "设备凭据无效",
                details={"reason": "secret_mismatch"},
            )
        principal = _principal(row)
        await self._tenants.assert_active(principal.tenant_id)
        self._assert_status(principal)
        return principal

    async def principal_for_topic(
        self, tenant_id: UUID, device_type: str, device_id: UUID
    ) -> DevicePrincipal:
        row = await self._repo.get_device(tenant_id, device_id)
        if row is None:
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "MQTT 主题设备不存在",
                details={"reason": "device_unknown"},
            )
        principal = _principal(row)
        if device_type and principal.device_type and device_type.lower() != principal.device_type.lower():
            raise AppError(
                ErrorCode.AUTH_INVALID_TOKEN,
                "MQTT 主题设备类型与设备档案不一致",
                details={
                    "reason": "device_type_mismatch",
                    "expected": principal.device_type,
                    "actual": device_type,
                },
            )
        await self._tenants.assert_active(principal.tenant_id)
        self._assert_status(principal)
        return principal

    async def assert_topic_allowed(self, username: str, topic: str) -> bool:
        parsed = parse_mqtt_topic(topic, self._settings.mqtt_topic_prefix)
        if parsed is None:
            return False
        tenant_id, device_key = parse_mqtt_username(username)
        if tenant_id is None or not device_key:
            return False
        tenant, _, device_id, _ = parsed
        if tenant != tenant_id:
            return False
        rows = await self._repo.resolve_by_key(device_key, tenant_id)
        if len(rows) != 1:
            return False
        row = rows[0]
        if UUID(str(row["device_id"])) != device_id:
            return False
        if row["status"] == "RETIRED":
            return False
        return True

    # --------------------------------------------------------------- accept
    async def accept_http(
        self, principal: DevicePrincipal, messages: list[IngestMessage]
    ) -> IngestOutcome:
        self._enforce_batch(messages)
        await self._enforce_rate(principal, len(messages))
        outcome = await self._accept(principal, messages, channel="http")
        self._stats["http_accepted"] += outcome.accepted
        self._stats["http_duplicates"] += outcome.duplicates
        return outcome

    async def accept_mqtt(
        self,
        principal: DevicePrincipal,
        messages: list[IngestMessage],
        *,
        topic_kind: str,
    ) -> IngestOutcome:
        normalized: list[IngestMessage] = []
        for message in messages:
            if message.event_type == EventType.TELEMETRY and topic_kind == "event":
                message = message.model_copy(update={"event_type": EventType.EVENT})
            normalized.append(message)
        await self._enforce_rate(principal, len(normalized))
        outcome = await self._accept(principal, normalized, channel="mqtt")
        self._stats["mqtt_accepted"] += outcome.accepted
        self._stats["mqtt_duplicates"] += outcome.duplicates
        return outcome

    async def _accept(
        self, principal: DevicePrincipal, messages: list[IngestMessage], *, channel: str
    ) -> IngestOutcome:
        items: list[tuple[str, str]] = []
        for message in messages:
            envelope = self._normalize(principal, message)
            event_id = envelope["eventId"]
            claimed = True
            if message.event_id is not None:
                claim_key = f"{INGEST_DEDUPE_KEY}:{principal.tenant_id}:{event_id}"
                claimed = await self._redis.set_nx(
                    claim_key, "1", self._settings.ingest_dedupe_ttl_s
                )
            if not claimed:
                items.append((event_id, "duplicate"))
                continue
            try:
                await self._producer.publish(
                    RAW_TOPIC, envelope, key=str(principal.device_id)
                )
            except AppError:
                if message.event_id is not None:
                    await self._redis.delete(
                        f"{INGEST_DEDUPE_KEY}:{principal.tenant_id}:{event_id}"
                    )
                raise
            items.append((event_id, "accepted"))
            await self._touch_heartbeat(principal)
        return IngestOutcome(channel=channel, items=items)

    # ---------------------------------------------------------- validation
    def _normalize(
        self, principal: DevicePrincipal, message: IngestMessage
    ) -> dict[str, Any]:
        if message.tenant_id is not None and message.tenant_id != principal.tenant_id:
            raise AppError(
                ErrorCode.TENANT_MISMATCH,
                "消息租户与设备身份不一致",
                details={"reason": "tenant_mismatch"},
            )
        if message.device_id is not None and message.device_id != principal.device_id:
            raise AppError(
                ErrorCode.FORBIDDEN,
                "消息设备与设备身份不一致",
                details={"reason": "device_mismatch"},
            )
        now = utcnow()
        device_ts = message.device_ts or now
        if device_ts.tzinfo is None:
            device_ts = device_ts.replace(tzinfo=UTC)
        if device_ts > now + timedelta(seconds=self._settings.ingest_max_clock_skew_s):
            raise AppError(
                ErrorCode.EVT_SCHEMA_INVALID,
                "设备时间超出允许的时钟偏差",
                details={"deviceTs": iso(device_ts), "maxSkewSeconds": self._settings.ingest_max_clock_skew_s},
            )
        event_id = message.event_id or uuid7()
        envelope: dict[str, Any] = {
            "eventId": str(event_id),
            "tenantId": str(principal.tenant_id),
            "deviceId": str(principal.device_id),
            "deviceKey": principal.device_key,
            "eventType": message.event_type.value,
            "level": message.level.value,
            "deviceTs": iso(device_ts),
            "rawCode": message.raw_code,
            "rawRef": message.raw_ref,
            "payload": message.payload,
        }
        if message.event_key:
            envelope["eventKey"] = message.event_key
        if message.replay_of is not None:
            envelope["replayOf"] = str(message.replay_of)
        return envelope

    def _enforce_batch(self, messages: list[IngestMessage]) -> None:
        if not messages:
            raise AppError(ErrorCode.EVT_SCHEMA_INVALID, "messages 不能为空")
        if len(messages) > self._settings.ingest_max_batch:
            raise AppError(
                ErrorCode.EVT_SCHEMA_INVALID,
                "单次上报条数超限",
                details={"maxBatch": self._settings.ingest_max_batch, "actual": len(messages)},
            )

    async def _enforce_rate(self, principal: DevicePrincipal, amount: int) -> None:
        try:
            qps = int(principal.labels.get("ingestQps") or self._settings.ingest_device_qps)
        except (TypeError, ValueError):
            qps = self._settings.ingest_device_qps
        window = int(datetime.now(UTC).timestamp())
        allowed, retry_after = await self._redis.rate_limit(
            f"{INGEST_QPS_KEY}:{principal.tenant_id}:{principal.device_id}:{window}",
            qps,
            1,
            amount=amount,
        )
        if not allowed:
            self._stats["rate_limited"] += 1
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "设备上报超过限流阈值",
                details={"qps": qps, "requested": amount},
                headers={"Retry-After": str(retry_after or 1)},
            )

    async def _touch_heartbeat(self, principal: DevicePrincipal) -> None:
        """按设备心跳周期节流刷新在线状态，避免每条消息都写 PostgreSQL。"""
        ttl = max(5, min(self._settings.heartbeat_default_interval_s, 60))
        allowed = await self._redis.set_nx(
            f"{INGEST_HEARTBEAT_KEY}:{principal.tenant_id}:{principal.device_id}", "1", ttl
        )
        if not allowed:
            return
        try:
            await self._repo.touch_heartbeat(principal.tenant_id, principal.device_id)
        except Exception:  # noqa: BLE001 - 心跳刷新失败不影响数据接入
            pass

    def _assert_status(self, principal: DevicePrincipal) -> None:
        if principal.status == "RETIRED":
            raise AppError(
                ErrorCode.DEV_INVALID_STATE,
                "设备已退役，禁止接入",
                details={"deviceId": str(principal.device_id), "status": principal.status},
            )
        if principal.status == "MIGRATING":
            raise AppError(
                ErrorCode.CELL_MIGRATING,
                "设备正在迁移，请按连接寻址结果重连",
                details={"deviceId": str(principal.device_id)},
                headers={"Retry-After": "30"},
            )

    # ---------------------------------------------------------------- stats
    def record_mqtt_error(self, code: str) -> None:
        self._stats["mqtt_rejected"] += 1

    def stats(
        self,
        *,
        mqtt_enabled: bool,
        mqtt_connected: bool,
        mqtt_dropped: int = 0,
    ) -> dict[str, Any]:
        return {
            **self._stats,
            "mqtt_dropped": mqtt_dropped,
            "mqtt_enabled": mqtt_enabled,
            "mqtt_connected": mqtt_connected,
        }


def _principal(row: dict[str, Any]) -> DevicePrincipal:
    return DevicePrincipal(
        tenant_id=UUID(str(row["tenant_id"])),
        device_id=UUID(str(row["device_id"])),
        device_key=str(row["device_key"]),
        device_type=str(row.get("device_type") or ""),
        status=str(row["status"]),
        labels=dict(row.get("labels") or {}),
    )


def parse_mqtt_username(username: str) -> tuple[UUID | None, str]:
    """MQTT 用户名格式 ``{tenantId}:{deviceKey}``。"""
    if ":" not in username:
        return None, ""
    tenant_text, device_key = username.split(":", 1)
    try:
        return UUID(tenant_text), device_key
    except ValueError:
        return None, ""


def parse_mqtt_topic(
    topic: str, prefix: str = "v1"
) -> tuple[UUID, str, UUID, str] | None:
    parts = topic.split("/")
    expected = 5
    if len(parts) != expected or parts[0] != prefix:
        return None
    try:
        tenant_id = UUID(parts[1])
        device_id = UUID(parts[3])
    except ValueError:
        return None
    kind = parts[4]
    if kind not in ("up", "event"):
        return None
    device_type = parts[2]
    if not device_type:
        return None
    return tenant_id, device_type, device_id, kind


def event_id_from_idempotency_key(tenant_id: UUID, device_id: UUID, key: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"iov-ingest:{tenant_id}:{device_id}:{key}")
