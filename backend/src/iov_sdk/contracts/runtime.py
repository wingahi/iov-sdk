"""运行时契约（事件 envelope / 指令 envelope / 告警 / 属性与服务调用）。"""

from __future__ import annotations

from datetime import datetime
from typing import Any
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
    command_id: UUID
    state: ReplyState
    error: dict[str, Any] | None = None
    ts: datetime | None = None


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
