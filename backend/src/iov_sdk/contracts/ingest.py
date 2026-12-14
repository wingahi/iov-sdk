"""设备直连接入契约：HTTP 上报报文与 MQTT 鉴权/ACL 钩子。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from iov_sdk.contracts.common import AlertLevel, ApiModel, EventType


class IngestMessage(ApiModel):
    """设备直报的单条消息；tenantId/deviceId 只做一致性校验，不作为身份来源。"""

    tenant_id: UUID | None = None
    device_id: UUID | None = None
    event_id: UUID | None = None
    event_type: EventType = EventType.TELEMETRY
    event_key: str | None = Field(default=None, max_length=128)
    level: AlertLevel = AlertLevel.INFO
    device_ts: datetime | None = None
    raw_code: str = Field(default="", max_length=64)
    raw_ref: str = Field(default="", max_length=512)
    replay_of: UUID | None = None
    payload: dict[str, Any] = Field(min_length=1)


class BatchIngestRequest(ApiModel):
    messages: list[IngestMessage] = Field(min_length=1)


class IngestItemOut(ApiModel):
    index: int
    event_id: UUID
    status: Literal["accepted", "duplicate"]


class IngestResultOut(ApiModel):
    accepted: int
    duplicates: int
    channel: str
    items: list[IngestItemOut] = Field(default_factory=list)
    server_time: datetime


class IngestStatsOut(ApiModel):
    http_accepted: int
    http_duplicates: int
    mqtt_accepted: int
    mqtt_duplicates: int
    mqtt_rejected: int
    mqtt_dropped: int
    rate_limited: int
    mqtt_enabled: bool
    mqtt_connected: bool


class RawConsumerStatusOut(ApiModel):
    """原始报文消费者状态（运行时开关 + 消费监控）。"""

    enabled: bool
    running: bool
    ready: bool
    default_enabled: bool
    started_at: datetime | None = None
    updated_by: str = ""
    updated_at: datetime | None = None
    processed: int = 0
    failed: int = 0
    skipped: int = 0
    retained: int = 0
    raw_stored: int = 0
    raw_ingested: int = 0
    lag: int = 0
    processing_rate: float = 0.0
    error_rate: float = 0.0
    last_error: str | None = None
    last_error_at: datetime | None = None
    last_message_at: datetime | None = None


class RawConsumerSwitchOut(ApiModel):
    changed: bool
    status: RawConsumerStatusOut


class TenantConsumptionPolicyIn(ApiModel):
    # 取值在路由层按 consume/retain/skip 校验，非法模式返回 422 而不是通用参数 400。
    mode: str = Field(min_length=1, max_length=16)


class TenantConsumptionPolicyOut(ApiModel):
    tenant_id: UUID
    mode: Literal["consume", "retain", "skip"]
    updated_by: str = ""
    updated_at: datetime | None = None


class MqttHookModel(BaseModel):
    """EMQX HTTP 钩子请求：字段名保持 EMQX 的小写约定，忽略未知字段。"""

    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    clientid: str = ""
    client_id: str = Field(default="", alias="clientId")
    username: str = ""
    password: str = ""
    topic: str = ""
    action: str = ""


class MqttHookOut(BaseModel):
    result: Literal["allow", "deny"]
    is_superuser: bool = False
