"""北向契约通用模型。

字段命名遵循《05-详细设计》§0.2/§4：JSON 使用 camelCase，Python 使用 snake_case。
"""

from __future__ import annotations

from datetime import datetime
from enum import Enum
from typing import Generic, TypeVar

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

from iov_sdk.kernel import parse_semver


class ApiModel(BaseModel):
    model_config = ConfigDict(
        alias_generator=to_camel,
        populate_by_name=True,
        extra="forbid",
        str_strip_whitespace=True,
    )


T = TypeVar("T")


class Page(ApiModel, Generic[T]):
    items: list[T] = Field(default_factory=list)
    next_cursor: str | None = None


class ErrorBody(ApiModel):
    code: str
    message: str
    request_id: str
    details: dict = Field(default_factory=dict)


class DeviceStatus(str, Enum):
    REGISTERED = "REGISTERED"
    ACTIVE = "ACTIVE"
    DEGRADED = "DEGRADED"
    OFFLINE = "OFFLINE"
    MIGRATING = "MIGRATING"
    RETIRED = "RETIRED"


class AlertLevel(str, Enum):
    CRITICAL = "critical"
    MAJOR = "major"
    MINOR = "minor"
    WARNING = "warning"
    INFO = "info"


class EventType(str, Enum):
    TELEMETRY = "telemetry"
    EVENT = "event"
    ALARM = "alarm"
    LIFECYCLE = "lifecycle"
    COMMAND_REPLY = "command_reply"
    RAW_INGESTED = "raw_ingested"


class AlarmState(str, Enum):
    ACTIVE = "ACTIVE"
    ACKED = "ACKED"
    CLEARED = "CLEARED"
    SUPPRESSED = "SUPPRESSED"


class CommandState(str, Enum):
    CREATED = "CREATED"
    QUEUED = "QUEUED"
    SENT = "SENT"
    ACKED = "ACKED"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    REJECTED = "REJECTED"
    FAILED = "FAILED"
    EXPIRED = "EXPIRED"
    TIMEOUT = "TIMEOUT"
    CANCELED = "CANCELED"


class ReplyState(str, Enum):
    ACCEPTED = "accepted"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    TIMEOUT = "timeout"
    REJECTED = "rejected"
    EXPIRED = "expired"
    CANCELED = "canceled"


class DataLevel(str, Enum):
    L1 = "L1"
    L2 = "L2"
    L3 = "L3"
    L4 = "L4"


def ensure_semver(value: str, field_name: str = "version") -> str:
    parse_semver(value)
    return value


class Timestamped(ApiModel):
    created_at: datetime | None = None
    updated_at: datetime | None = None
