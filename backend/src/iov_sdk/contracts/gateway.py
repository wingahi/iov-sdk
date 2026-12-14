"""南向协议网关北向契约（JSON camelCase）。"""

from __future__ import annotations

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import Field

from iov_sdk.contracts.common import ApiModel


class GatewayCreate(ApiModel):
    name: str
    protocol: str
    config: dict[str, Any] = Field(default_factory=dict)
    description: str = ""


class GatewayUpdate(ApiModel):
    name: str | None = None
    config: dict[str, Any] | None = None
    description: str | None = None


class GatewayOut(ApiModel):
    gateway_id: UUID
    tenant_id: UUID
    name: str
    protocol: str
    status: str
    config: dict[str, Any] = Field(default_factory=dict)
    description: str = ""
    last_error: str | None = None
    last_started_at: datetime | None = None
    created_at: datetime
    updated_at: datetime


class GatewayHealthOut(ApiModel):
    gateway_id: UUID
    protocol: str
    status: str
    connections: int = 0
    last_error: str | None = None
    started_at: datetime | None = None
    stats: dict[str, Any] = Field(default_factory=dict)


class ConnectionOut(ApiModel):
    connection_id: UUID
    gateway_id: UUID
    device_id: UUID | None = None
    device_key: str = ""
    state: str
    remote_addr: str = ""
    session_id: str = ""
    connected_at: datetime | None = None
    last_seen_at: datetime | None = None
    metrics: dict[str, Any] = Field(default_factory=dict)


class PointCreate(ApiModel):
    source: str
    target: str
    data_type: str = "float"
    scale: float = 1.0
    offset: float = 0.0
    unit: str | None = None
    enum_map: dict[str, str] = Field(default_factory=dict)
    writable: bool = False
    device_id: UUID | None = None
    device_key: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)


class PointUpdate(ApiModel):
    source: str | None = None
    target: str | None = None
    data_type: str | None = None
    scale: float | None = None
    offset: float | None = None
    unit: str | None = None
    enum_map: dict[str, str] | None = None
    writable: bool | None = None
    device_id: UUID | None = None
    device_key: str | None = None
    metadata: dict[str, Any] | None = None


class PointOut(ApiModel):
    point_id: UUID
    gateway_id: UUID
    tenant_id: UUID
    protocol: str
    source: str
    target: str
    data_type: str
    scale: float
    offset: float
    unit: str | None = None
    enum_map: dict[str, str] = Field(default_factory=dict)
    writable: bool = False
    device_id: UUID | None = None
    device_key: str = ""
    metadata: dict[str, Any] = Field(default_factory=dict)
    created_at: datetime
    updated_at: datetime


class UplinkRequest(ApiModel):
    device_key: str | None = None
    frame: Any = None
    encoding: str = ""
    event_type: str | None = None
    event_key: str | None = None
    device_ts: datetime | None = None
    raw_code: str | None = None


class UplinkOut(ApiModel):
    gateway_id: UUID
    protocol: str
    device_id: UUID
    device_key: str
    decoded: dict[str, Any] = Field(default_factory=dict)
    envelope: dict[str, Any] = Field(default_factory=dict)


class DownlinkRequest(ApiModel):
    device_key: str | None = None
    command_id: str | None = None
    service: str
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_ms: int = 5000


class DownlinkOut(ApiModel):
    gateway_id: UUID
    protocol: str
    sent: bool = False
    encoded: Any = None
    command_id: str | None = None
