"""运行时契约（事件 envelope / 指令 envelope / 告警 / 属性与服务调用）。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import Field, field_validator, model_validator

from iov_sdk.contracts.common import (
    AlertLevel,
    ApiModel,
    CommandState,
    EventType,
    ReplyState,
    ensure_semver,
)


class EventEnvelope(ApiModel):
    event_id: UUID
    tenant_id: UUID
    device_id: UUID
    device_key: str
    event_type: EventType
    event_key: str
    level: AlertLevel
    device_ts: datetime
    server_ts: datetime
    model_id: str
    model_version: str
    mapping_version: str
    schema_version: str
    raw_code: str
    payload: dict[str, Any]
    raw_ref: str
    replay_of: UUID | None = None
    is_current: bool = True
    ingest_version: int | None = None

    @field_validator("model_version", "mapping_version", "schema_version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)


class EventListOut(ApiModel):
    items: list[EventEnvelope]
    next_cursor: str | None = None
    partial: bool = False
    uncovered_cells: list[str] = Field(default_factory=list)


class CommandCreate(ApiModel):
    service: str = Field(min_length=1, max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_ms: int = Field(default=5000, ge=1, le=600_000)
    idempotency_key: str | None = Field(default=None, max_length=200)


class CommandOut(ApiModel):
    command_id: UUID
    tenant_id: UUID
    device_id: UUID
    service: str
    params: dict[str, Any]
    timeout_ms: int
    idempotency_key: str | None
    state: CommandState
    attempt: int
    cell_id: str
    epoch: int
    expires_at: datetime
    error: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


class CommandReply(ApiModel):
    """设备/网关回执。commandId 与 idempotencyKey 至少提供一个。"""

    command_id: UUID | None = None
    idempotency_key: str | None = Field(default=None, max_length=200)
    state: ReplyState
    error: dict[str, Any] | None = None
    device_ts: datetime | None = None
    # 设备侧回执唯一标识；提供时作为首选去重键
    reply_id: str | None = Field(default=None, max_length=100)


class CommandReplyOut(ApiModel):
    command_id: UUID
    tenant_id: UUID
    device_id: UUID
    state: CommandState
    reply_state: ReplyState
    idempotency_key: str | None
    late_reply: bool
    duplicate: bool
    received_at: datetime


class CommandReplyRecordOut(ApiModel):
    """回执明细：保留设备原文、合并后状态与迟到标记，用于终态对账。"""

    reply_id: UUID
    reply_key: str
    idempotency_key: str | None = None
    reply_state: ReplyState
    applied_state: CommandState
    error: dict[str, Any] | None = None
    device_ts: datetime | None = None
    received_at: datetime
    late_reply: bool = False


class CommandAttemptOut(ApiModel):
    """指令投递尝试：记录每次下发与回执合并的中间结果。"""

    attempt: int
    ts: datetime
    error: dict[str, Any] | None = None
    reply_state: ReplyState | None = None


class CommandReplyDetailOut(ApiModel):
    command: CommandOut
    replies: list[CommandReplyRecordOut] = Field(default_factory=list)
    attempts: list[CommandAttemptOut] = Field(default_factory=list)


class PropertyWriteRequest(ApiModel):
    values: dict[str, Any] = Field(min_length=1)
    idempotency_key: str | None = Field(default=None, max_length=200)


class PropertyReadOut(ApiModel):
    device_id: UUID
    values: dict[str, Any]
    epoch: int
    model_version: str | None


class ServiceCallRequest(ApiModel):
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_ms: int = Field(default=5000, ge=1, le=600_000)
    idempotency_key: str | None = Field(default=None, max_length=200)


class AlarmOut(ApiModel):
    alarm_id: UUID
    tenant_id: UUID
    device_id: UUID
    code: str
    level: AlertLevel
    state: str
    first_seen: datetime
    last_seen: datetime
    count: int
    cleared_at: datetime | None
    dedupe_key: str
    suppressed_by: str | None
    suppressed_until: datetime | None


class AlarmPatch(ApiModel):
    action: str = Field(pattern="^(ack|silence|clear)$")
    reason: str | None = Field(default=None, max_length=500)
    until: datetime | None = None

    @model_validator(mode="after")
    def _silence(self) -> AlarmPatch:
        if self.action == "silence" and self.until is None:
            raise ValueError("silence 必须提供 until")
        return self


class AlarmListOut(ApiModel):
    items: list[AlarmOut]
    next_cursor: str | None = None


class DlqEntryOut(ApiModel):
    dlq_id: UUID
    tenant_id: UUID
    device_id: UUID | None = None
    subscription_id: UUID | None = None
    event_id: UUID | None = None
    target_type: str = ""
    raw_ref: str = ""
    reason: str
    detail: str = ""
    retry_count: int = 0
    max_retry: int = 0
    status: str = "PENDING"
    replay_count: int = 0
    replayed_at: datetime | None = None
    ts: datetime


class DlqListOut(ApiModel):
    items: list[DlqEntryOut]
    next_cursor: str | None = None


class DlqReplayOut(ApiModel):
    dlq_id: UUID
    status: str
    duplicate: bool = False
    subscription_id: UUID | None = None
    event_id: UUID | None = None
    replayed_at: datetime | None = None


class DlqReplayBatchRequest(ApiModel):
    dlq_ids: list[UUID] = Field(min_length=1, max_length=100)


class DlqReplayBatchItem(ApiModel):
    dlq_id: UUID
    status: str
    duplicate: bool = False
    error: dict[str, Any] | None = None


class DlqReplayBatchOut(ApiModel):
    requested: int
    replayed: int
    duplicates: int
    failed: int
    items: list[DlqReplayBatchItem]


# --------------------------------------------------------------- inbound webhook
class InboundWebhookCreate(ApiModel):
    """业务系统注册反向 Webhook 回调配置；secret 仅用于平台验签，不对外返回。"""

    name: str = Field(min_length=1, max_length=128)
    description: str = Field(default="", max_length=500)
    secret: str = Field(min_length=16, max_length=512)
    clock_skew_s: int = Field(default=300, ge=1, le=3600)


class InboundWebhookUpdate(ApiModel):
    status: Literal["ACTIVE", "DISABLED"]


class InboundWebhookOut(ApiModel):
    webhook_id: UUID
    tenant_id: UUID
    name: str
    description: str = ""
    status: str
    clock_skew_s: int
    endpoint: str
    last_received_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class InboundWebhookListOut(ApiModel):
    items: list[InboundWebhookOut] = Field(default_factory=list)


class InboundWebhookEvent(ApiModel):
    """入站报文体；idempotencyKey 可放在报文或 X-IOV-Idempotency-Key 头。"""

    event_type: str = Field(min_length=1, max_length=128)
    idempotency_key: str | None = Field(default=None, max_length=200)
    occurred_at: datetime | None = None
    data: dict[str, Any] = Field(default_factory=dict)


class InboundWebhookDeliveryOut(ApiModel):
    delivery_id: UUID
    tenant_id: UUID
    webhook_id: UUID
    idempotency_key: str
    status: str
    event_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    result: dict[str, Any] = Field(default_factory=dict)
    duplicate: bool = False
    received_at: datetime
    processed_at: datetime | None = None


class InboundWebhookDeliveryListOut(ApiModel):
    items: list[InboundWebhookDeliveryOut] = Field(default_factory=list)
    next_cursor: str | None = None
