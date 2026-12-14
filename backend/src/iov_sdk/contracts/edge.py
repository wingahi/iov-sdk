"""边缘代理契约（《05》§1.12）：注册、本地归一、补传与状态。"""

from __future__ import annotations

from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import Field, field_validator

from iov_sdk.contracts.common import AlertLevel, ApiModel, EventType


class ThresholdRuleIn(ApiModel):
    field: str = Field(min_length=1, max_length=128)
    op: Literal["gt", "ge", "lt", "le", "eq", "ne"]
    threshold: float
    code: str = Field(min_length=1, max_length=128)
    level: AlertLevel = AlertLevel.WARNING
    message: str | None = Field(default=None, max_length=256)
    rule_id: str | None = Field(default=None, alias="ruleId", max_length=128)


class EdgeAgentUpsert(ApiModel):
    name: str | None = Field(default=None, max_length=128)
    cell_id: str | None = Field(default=None, alias="cellId", max_length=64)
    site_id: UUID | None = Field(default=None, alias="siteId")
    status: Literal["ACTIVE", "OFFLINE", "DISABLED"] = "ACTIVE"
    threshold_rules: list[ThresholdRuleIn] = Field(default_factory=list)
    spool_max_days: int = Field(default=7, ge=1, le=365)
    spool_max_disk_ratio: float = Field(default=0.2, gt=0, le=1)

    @field_validator("threshold_rules")
    @classmethod
    def _unique_rules(cls, rules: list[ThresholdRuleIn]) -> list[ThresholdRuleIn]:
        seen: set[str] = set()
        for rule in rules:
            key = rule.rule_id or f"{rule.field}.{rule.op}.{rule.code}"
            if key in seen:
                raise ValueError(f"重复的阈值规则: {key}")
            seen.add(key)
        return rules


class EdgeAgentOut(ApiModel):
    tenant_id: UUID
    edge_id: str
    name: str | None = None
    cell_id: str | None = None
    site_id: UUID | None = None
    status: str
    threshold_rules: list[ThresholdRuleIn] = Field(default_factory=list)
    spool_max_days: int = 7
    spool_max_disk_ratio: float = 0.2
    last_seen_at: datetime | None = None
    last_ingest_at: datetime | None = None
    last_flush_at: datetime | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None


class EdgeIngestRequest(ApiModel):
    device_id: UUID
    raw: dict[str, Any]
    event_type: EventType = EventType.TELEMETRY
    event_key: str | None = Field(default=None, max_length=128)
    device_ts: Any | None = Field(default=None, alias="deviceTs")
    units: dict[str, str] = Field(default_factory=dict)
    # 边缘本地生成的稳定 eventId；提供后可用于验证入队/补传幂等。
    event_id: UUID | None = Field(default=None, alias="eventId")


class EdgeIngestOut(ApiModel):
    stored: int
    duplicates: int
    failed: int = 0
    events: list[dict[str, Any]] = Field(default_factory=list)
    units: dict[str, str | None] = Field(default_factory=dict)
    conversions: dict[str, dict[str, str]] = Field(default_factory=dict)
    device_ts: datetime
    server_ts: datetime
    skew_seconds: float


class EdgeFlushRequest(ApiModel):
    online: bool = True
    batch: int = Field(default=500, ge=1, le=5000)


class EdgeFlushOut(ApiModel):
    sent: int
    remaining: int
    offline: bool
    event_ids: list[str] = Field(default_factory=list)
    ordered: bool = True


class EdgeStatusOut(ApiModel):
    edge_id: str
    spool_count: int
    spool_usage_ratio: float
    spool_oldest_ts: datetime | None = None
    spool_max_attempts: int = 0
    by_priority: dict[str, dict[str, Any]] = Field(default_factory=dict)
    last_seen_at: datetime | None = None
    last_ingest_at: datetime | None = None
    last_flush_at: datetime | None = None
