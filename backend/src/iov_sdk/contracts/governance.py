"""治理域契约（物模型 / 映射 / 驱动 / 配置 / 租户 / 审计）。"""

from __future__ import annotations

import ipaddress
from datetime import datetime
from typing import Any, Literal
from uuid import UUID

from pydantic import Field, field_validator, model_validator

from iov_sdk.contracts.common import AlertLevel, ApiModel, ensure_semver


# ---------------------------------------------------------------------------
# 物模型
# ---------------------------------------------------------------------------


class ModelProperty(ApiModel):
    key: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    type: Literal["float", "int", "bool", "string", "enum"]
    unit: str | None = Field(default=None, max_length=32)
    dimension: str | None = Field(default=None, max_length=32)
    min: float | None = None
    max: float | None = None
    default: Any = None
    access: Literal["r", "rw", "w"] = "r"
    enum: dict[str, str] | None = None

    @model_validator(mode="after")
    def _check(self) -> ModelProperty:
        if self.type in ("float", "int") and not self.unit:
            raise ValueError(f"数值属性 {self.key} 必须声明单位")
        if self.type == "enum" and not self.enum:
            raise ValueError(f"枚举属性 {self.key} 必须声明 enum 字典")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"属性 {self.key} 的 min 不能大于 max")
        return self


class ModelEvent(ApiModel):
    key: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    level: AlertLevel
    params: dict[str, str] = Field(default_factory=dict)
    dedupe_window_sec: int = Field(default=300, ge=0)
    suppress_expr: str = Field(default="false", min_length=1, max_length=1000)


class ModelService(ApiModel):
    key: str = Field(min_length=1, max_length=64)
    name: str = Field(min_length=1, max_length=128)
    input: dict[str, str] = Field(default_factory=dict)
    output: dict[str, str] = Field(default_factory=dict)
    timeout_ms: int = Field(default=5000, ge=1, le=600_000)
    idempotency: Literal["required", "optional"]
    async_reply: bool


class ModelDefinitionCreate(ApiModel):
    model_id: str = Field(min_length=1, max_length=128)
    product_key: str = Field(min_length=1, max_length=64)
    model_version: str
    schema_version: str
    properties: list[ModelProperty] = Field(default_factory=list)
    events: list[ModelEvent] = Field(default_factory=list)
    services: list[ModelService] = Field(default_factory=list)

    @field_validator("model_version", "schema_version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)

    @model_validator(mode="after")
    def _unique_keys(self) -> ModelDefinitionCreate:
        for name, items in (
            ("properties", self.properties),
            ("events", self.events),
            ("services", self.services),
        ):
            keys = [item.key for item in items]
            if len(keys) != len(set(keys)):
                raise ValueError(f"{name} 存在重复 key")
        return self


class ModelOut(ModelDefinitionCreate):
    definition_id: UUID
    tenant_id: UUID
    status: str
    created_at: datetime
    published_at: datetime | None


# ---------------------------------------------------------------------------
# 映射
# ---------------------------------------------------------------------------


class MappingScope(ApiModel):
    type: Literal["device", "model", "tenant"]
    device_id: UUID | None = None
    model_id: str | None = None

    @model_validator(mode="after")
    def _check(self) -> MappingScope:
        if self.type == "device" and self.device_id is None:
            raise ValueError("scope.type=device 时必须提供 deviceId")
        if self.type == "model" and not self.model_id:
            raise ValueError("scope.type=model 时必须提供 modelId")
        return self


class MappingRule(ApiModel):
    source: str = Field(min_length=1, max_length=256)
    target: str = Field(min_length=1, max_length=128)
    transform: str | None = Field(default=None, max_length=512)
    unit: str | None = Field(default=None, max_length=32)
    enum: dict[str, str] | None = None
    lookup: str | None = Field(default=None, max_length=128)

    @field_validator("source")
    @classmethod
    def _source(cls, value: str) -> str:
        if not value.startswith("$"):
            raise ValueError("source 必须以 $ 开头")
        return value


class MappingCreate(ApiModel):
    mapping_key: str = Field(min_length=1, max_length=128)
    mapping_version: str
    model_id: str = Field(min_length=1, max_length=128)
    scope: MappingScope
    rules: list[MappingRule] = Field(min_length=1)

    @field_validator("mapping_version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)


class MappingUpdate(MappingCreate):
    mapping_id: UUID


class MappingOut(MappingCreate):
    mapping_id: UUID
    tenant_id: UUID
    status: str
    created_at: datetime
    updated_at: datetime


class MappingValidateRequest(ApiModel):
    mapping: MappingCreate | None = None
    mapping_id: UUID | None = None

    @model_validator(mode="after")
    def _one_of(self) -> MappingValidateRequest:
        if (self.mapping is None) == (self.mapping_id is None):
            raise ValueError("mapping 与 mappingId 必须二选一")
        return self


class MappingValidateResult(ApiModel):
    valid: bool
    errors: list[dict] = Field(default_factory=list)
    targets: list[str] = Field(default_factory=list)


# ---------------------------------------------------------------------------
# 驱动
# ---------------------------------------------------------------------------


class DriverResources(ApiModel):
    cpu: str = Field(default="0.5", max_length=16)
    memory: str = Field(default="512Mi", max_length=16)


class DriverNetwork(ApiModel):
    allow: list[str] = Field(default_factory=list)

    @field_validator("allow")
    @classmethod
    def _cidrs(cls, values: list[str]) -> list[str]:
        for entry in values:
            text = entry.strip()
            network = None
            port_text = ""
            try:
                network = ipaddress.ip_network(text, strict=False)
            except ValueError:
                host, sep, port_text = text.rpartition(":")
                if not sep or not port_text:
                    raise ValueError(f"非法 CIDR: {entry}") from None
                try:
                    network = ipaddress.ip_network(host, strict=False)
                except ValueError as exc:
                    raise ValueError(f"非法 CIDR: {entry}") from exc
                try:
                    port = int(port_text)
                except ValueError as exc:
                    raise ValueError(f"非法端口: {entry}") from exc
                if port < 1 or port > 65535:
                    raise ValueError(f"非法端口: {entry}") from None
            if network.prefixlen == 0 or network.network_address.is_unspecified:
                raise ValueError(f"禁止全网白名单: {entry}")
            min_prefix = 48 if isinstance(network, ipaddress.IPv6Network) else 16
            if network.prefixlen < min_prefix:
                raise ValueError(f"禁止过宽网络白名单: {entry}")
        return values


class DriverDeviceAccess(ApiModel):
    serial: list[str] = Field(default_factory=list)
    usb: list[str] = Field(default_factory=list)


class DriverCompatibility(ApiModel):
    platform: str = Field(default="*", max_length=64)
    models: list[str] = Field(default_factory=list)


class DriverSignature(ApiModel):
    alg: str = Field(min_length=1, max_length=32)
    value: str = Field(min_length=1, max_length=4096)


class DriverManifest(ApiModel):
    driver_id: str = Field(min_length=1, max_length=128)
    version: str
    protocol: str = Field(min_length=1, max_length=64)
    entrypoint: str = Field(min_length=1, max_length=256)
    runtime: str = Field(min_length=1, max_length=512)
    ipc_version: str = Field(min_length=1, max_length=32)
    resources: DriverResources = Field(default_factory=DriverResources)
    network: DriverNetwork = Field(default_factory=DriverNetwork)
    device_access: DriverDeviceAccess = Field(default_factory=DriverDeviceAccess)
    compatibility: DriverCompatibility = Field(default_factory=DriverCompatibility)
    signature: DriverSignature

    @field_validator("version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)

    @field_validator("runtime")
    @classmethod
    def _oci(cls, value: str) -> str:
        if not value.startswith("oci://"):
            raise ValueError("runtime 必须为 oci:// 镜像")
        return value


class DriverOut(ApiModel):
    driver_id: UUID
    driver_key: str
    protocol: str
    current_version: str | None
    versions: list[dict]
    created_at: datetime
    updated_at: datetime


class DriverUpgradeRequest(ApiModel):
    version: str
    percent: int = Field(default=100, ge=1, le=100)

    @field_validator("version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)


# ---------------------------------------------------------------------------
# 驱动运行时
# ---------------------------------------------------------------------------


class DriverInstanceStart(ApiModel):
    version: str | None = None
    cell_id: str | None = Field(default=None, max_length=128)
    config: dict[str, Any] = Field(default_factory=dict)
    credential: str | None = Field(default=None, max_length=4096)

    @field_validator("version")
    @classmethod
    def _semver(cls, value: str | None) -> str | None:
        return ensure_semver(value) if value else None


class DriverInstanceOut(ApiModel):
    instance_id: UUID
    driver_id: UUID
    version: str
    cell_id: str
    state: str
    container_id: str | None = None
    restart_count: int = 0
    image_digest: str | None = None
    ipc_socket: str | None = None
    last_health: dict[str, Any] | None = None
    last_error: str | None = None
    started_at: datetime | None = None
    stopped_at: datetime | None = None
    updated_at: datetime | None = None


class DriverInstanceListOut(ApiModel):
    items: list[DriverInstanceOut] = Field(default_factory=list)


class DriverHealthPoint(ApiModel):
    ts: datetime
    state: str
    metrics: dict[str, Any] = Field(default_factory=dict)
    restarts: int = 0


class DriverHealthOut(ApiModel):
    instance_id: UUID
    driver_id: UUID
    state: str
    circuit_state: str
    restarts: int = 0
    last_health: dict[str, Any] = Field(default_factory=dict)
    updated_at: datetime | None = None
    history: list[DriverHealthPoint] = Field(default_factory=list)


class DriverInvokeRequest(ApiModel):
    method: str = Field(min_length=1, max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)
    timeout_ms: int = Field(default=5000, ge=1, le=600_000)


class DriverInvokeOut(ApiModel):
    instance_id: UUID
    method: str
    result: Any = None


class DriverConfigPush(ApiModel):
    config: dict[str, Any] = Field(default_factory=dict)


class DriverConfigPushOut(ApiModel):
    instance_id: UUID
    collection_interval_s: float = 0.0
    result: Any = None


class DriverSubscribeRequest(ApiModel):
    device_id: UUID
    event_types: list[str] = Field(default_factory=list, max_length=16)


class DriverSubscribeOut(ApiModel):
    instance_id: UUID
    device_id: UUID
    event_types: list[str] = Field(default_factory=list)
    result: Any = None


# ---------------------------------------------------------------------------
# 配置 / 租户 / 审计
# ---------------------------------------------------------------------------


class ConfigScope(ApiModel):
    tenant_id: UUID | None = None
    cell_id: str | None = None
    site_id: UUID | None = None
    percent: int = Field(default=100, ge=1, le=100)


class ConfigPublish(ApiModel):
    scope: ConfigScope
    payload: dict
    version: str

    @field_validator("version")
    @classmethod
    def _semver(cls, value: str) -> str:
        return ensure_semver(value)


class ConfigOut(ApiModel):
    version_id: UUID
    tenant_id: UUID
    version: str
    revision: int
    scope: ConfigScope
    payload: dict
    status: str
    signature: str
    created_at: datetime
    published_at: datetime | None


class ConfigDeliveryOut(ApiModel):
    delivery_id: UUID
    target_type: Literal["DEVICE", "EDGE"]
    target_id: str
    version_id: UUID
    version: str
    revision: int
    scope: ConfigScope
    payload: dict
    status: str
    signature: str
    delivered_at: datetime


class TenantQuotas(ApiModel):
    devices: int = Field(default=1_000, ge=0)
    connections: int = Field(default=1_200, ge=0)
    qps: int = Field(default=1_000, ge=0)
    storage_bytes: int = Field(default=50 * 1024 * 1024 * 1024, ge=0)
    commands: int = Field(default=10_000, ge=0)


class TenantCreate(ApiModel):
    name: str = Field(min_length=1, max_length=200)
    status: Literal["ACTIVE", "SUSPENDED"] = "ACTIVE"
    quotas: TenantQuotas = Field(default_factory=TenantQuotas)


class TenantOut(ApiModel):
    tenant_id: UUID
    name: str
    status: str
    quotas: TenantQuotas
    created_at: datetime
    updated_at: datetime


class AuditOut(ApiModel):
    audit_id: UUID
    tenant_id: UUID
    actor: str
    action: str
    target: str
    before: dict | None
    after: dict | None
    ts: datetime
    result: str
    prev_hash: str
    hash: str
    security_critical: bool


class AuditExportRequest(ApiModel):
    from_time: datetime
    to_time: datetime
    limit: int = Field(default=1000, ge=1, le=100_000)


class SubscriptionBrokerTls(ApiModel):
    ca_cert_file: str | None = Field(default=None, max_length=1024)
    client_cert_file: str | None = Field(default=None, max_length=1024)
    client_key_file: str | None = Field(default=None, max_length=1024)
    insecure_skip_verify: bool = False

    @model_validator(mode="after")
    def _cert_pair(self) -> SubscriptionBrokerTls:
        if bool(self.client_cert_file) != bool(self.client_key_file):
            raise ValueError("TLS 客户端证书与私钥必须同时提供")
        return self


class SubscriptionBroker(ApiModel):
    host: str = Field(min_length=1, max_length=255)
    port: int = Field(default=1883, ge=1, le=65535)
    client_id: str | None = Field(default=None, max_length=255)
    username: str | None = Field(default=None, max_length=255)
    password: str | None = Field(default=None, max_length=512)
    # 凭据引用：从 backend 进程环境变量解析密码，避免把明文密钥写入订阅 JSON
    password_env: str | None = Field(default=None, max_length=255)
    tls: SubscriptionBrokerTls | None = None


class SubscriptionFilter(ApiModel):
    device_types: list[str] = Field(default_factory=list)
    site_ids: list[UUID] = Field(default_factory=list)
    device_ids: list[UUID] = Field(default_factory=list)
    event_types: list[str] = Field(default_factory=list)
    levels: list[AlertLevel] = Field(default_factory=list)


class SubscriptionTarget(ApiModel):
    type: Literal["mqtt", "webhook"]
    topic: str | None = Field(default=None, max_length=512)
    url: str | None = Field(default=None, max_length=2048)
    secret: str | None = Field(default=None, max_length=512)
    qos: int = Field(default=1, ge=0, le=2)
    broker: SubscriptionBroker | None = None

    @model_validator(mode="after")
    def _target(self) -> SubscriptionTarget:
        if self.type == "webhook" and not self.url:
            raise ValueError("webhook 目标必须提供 url")
        if self.type == "mqtt" and not self.topic:
            raise ValueError("mqtt 目标必须提供 topic")
        return self


class SubscriptionCreate(ApiModel):
    filter: SubscriptionFilter = Field(default_factory=SubscriptionFilter)
    target: SubscriptionTarget


class SubscriptionOut(SubscriptionCreate):
    subscription_id: UUID
    tenant_id: UUID
    cursor: str | None
    created_at: datetime
    updated_at: datetime


class ExportCreate(ApiModel):
    data_type: Literal["devices", "telemetry", "events", "alarms", "audit"]
    format: Literal["parquet", "json"] = "json"
    from_time: datetime
    to_time: datetime
    device_ids: list[UUID] = Field(default_factory=list)


class ExportTaskOut(ApiModel):
    task_id: UUID
    data_type: str
    format: str
    status: str
    row_count: int
    download_url: str | None
    error: dict | None
    created_at: datetime
    updated_at: datetime


class ImportTaskCreate(ApiModel):
    rows: list[dict] = Field(default_factory=list)
