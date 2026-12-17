"""设备目录域契约（vendor / device_model / device / site / asset / tags）。"""

from __future__ import annotations

from datetime import datetime
from uuid import UUID

from pydantic import Field, field_validator

from iov_sdk.contracts.common import ApiModel, DeviceStatus, ensure_semver
from iov_sdk.kernel import uuid7


class VendorCreate(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    contact: str | None = Field(default=None, max_length=200)
    sdk_version: str | None = Field(default=None, max_length=64)
    license_terms: str | None = Field(default=None, max_length=2000)
    protocols: list[str] = Field(default_factory=list)
    compatibility: dict = Field(default_factory=dict)


class VendorOut(VendorCreate):
    vendor_id: UUID
    tenant_id: UUID
    created_at: datetime
    updated_at: datetime


class DeviceModelCreate(ApiModel):
    vendor_id: UUID
    name: str = Field(min_length=1, max_length=200)
    device_type: str = Field(min_length=1, max_length=64)
    protocol: str = Field(min_length=1, max_length=64)
    capabilities: list[str] = Field(default_factory=list)
    firmware_range: str | None = Field(default=None, max_length=100)
    model_version: str = "1.0.0"

    @field_validator("model_version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)


class DeviceModelOut(DeviceModelCreate):
    model_id: UUID
    tenant_id: UUID
    created_at: datetime
    updated_at: datetime


class DeviceCreate(ApiModel):
    device_id: UUID = Field(default_factory=uuid7)
    device_key: str = Field(min_length=1, max_length=128)
    driver_id: UUID
    model_id: UUID
    mapping_id: UUID | None = None
    site_id: UUID | None = None
    room_id: UUID | None = None
    asset_id: UUID | None = None
    firmware_version: str | None = Field(default=None, max_length=100)
    install_location: str | None = Field(default=None, max_length=300)
    ip: str | None = Field(default=None, max_length=64)
    contact: str | None = Field(default=None, max_length=200)
    labels: dict[str, str] = Field(default_factory=dict)


class DeviceUpdate(ApiModel):
    device_key: str | None = Field(default=None, min_length=1, max_length=128)
    driver_id: UUID | None = None
    model_id: UUID | None = None
    mapping_id: UUID | None = None
    site_id: UUID | None = None
    room_id: UUID | None = None
    asset_id: UUID | None = None
    firmware_version: str | None = Field(default=None, max_length=100)
    install_location: str | None = Field(default=None, max_length=300)
    ip: str | None = Field(default=None, max_length=64)
    contact: str | None = Field(default=None, max_length=200)
    labels: dict[str, str] | None = None


class DeviceOut(ApiModel):
    device_id: UUID
    device_key: str
    tenant_id: UUID
    driver_id: UUID
    model_id: UUID
    mapping_id: UUID | None
    site_id: UUID | None
    room_id: UUID | None
    asset_id: UUID | None
    firmware_version: str | None
    status: DeviceStatus
    cell_id: str
    epoch: int
    install_location: str | None
    ip: str | None
    contact: str | None
    labels: dict[str, str]
    replaced_by: UUID | None
    replaced_at: datetime | None
    created_at: datetime
    updated_at: datetime


class TagCreate(ApiModel):
    key: str = Field(min_length=1, max_length=64)
    value: str = Field(max_length=512)


class TagUpdate(ApiModel):
    value: str = Field(max_length=512)


class DeviceLifecycleOut(ApiModel):
    device_id: UUID
    status: DeviceStatus
    last_heartbeat_at: datetime | None
    heartbeat_interval_s: int
    activated_at: datetime | None
    cell_id: str
    epoch: int
    server_time: datetime


class DeviceVersionsOut(ApiModel):
    device_id: UUID
    driver_version: str | None
    model_version: str | None
    mapping_version: str | None
    firmware_version: str | None
    config_version: str | None


class DeviceReplaceRequest(ApiModel):
    new_device_id: UUID = Field(default_factory=uuid7)
    driver_id: UUID | None = None
    model_id: UUID | None = None
    mapping_id: UUID | None = None
    firmware_version: str | None = None
    reason: str | None = Field(default=None, max_length=500)


class ImportTaskOut(ApiModel):
    task_id: UUID
    status: str
    total: int = 0
    accepted: int = 0
    rejected: int = 0
    failures: list[dict] = Field(default_factory=list)
    created_at: datetime
    updated_at: datetime


class DeviceImportRow(ApiModel):
    device_id: UUID | None = None
    device_key: str
    driver_id: UUID
    model_id: UUID
    mapping_id: UUID | None = None
    site_id: UUID | None = None
    room_id: UUID | None = None
    asset_id: UUID | None = None
    firmware_version: str | None = None
    install_location: str | None = None
    ip: str | None = None
    contact: str | None = None


class DeviceListOut(ApiModel):
    items: list[DeviceOut]
    next_cursor: str | None = None
