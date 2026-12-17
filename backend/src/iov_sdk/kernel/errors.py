"""稳定错误码与统一错误语义（对应《05-详细设计》§0.3、§4.3、§4.7）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any


@dataclass(frozen=True)
class ErrorSpec:
    http_status: int
    retryable: bool
    default_message: str


# 0.3 错误码表；新增码必须同步 HTTP/gRPC 状态、可重试性与客户端处置建议。
ERROR_SPECS: dict[str, ErrorSpec] = {
    "AUTH_INVALID_TOKEN": ErrorSpec(401, False, "token invalid or expired"),
    "AUTH_CACHE_MISS": ErrorSpec(503, True, "local auth cache unavailable"),
    # 北向 AK/SK 凭证生命周期（《05》§1.18）
    "CREDENTIAL_NOT_FOUND": ErrorSpec(404, False, "api credential not found"),
    "CREDENTIAL_INVALID_STATE": ErrorSpec(409, False, "credential state does not allow this operation"),
    "FORBIDDEN": ErrorSpec(403, False, "permission denied"),
    "TENANT_MISMATCH": ErrorSpec(403, False, "cross-tenant access denied"),
    "INVALID_ARGUMENT": ErrorSpec(400, False, "invalid argument"),
    "TENANT_QUOTA_EXCEEDED": ErrorSpec(429, True, "tenant quota exceeded"),
    "DEV_NOT_FOUND": ErrorSpec(404, False, "device not found"),
    "DEV_DUPLICATE": ErrorSpec(409, False, "device duplicate"),
    "DEV_OFFLINE": ErrorSpec(409, True, "device offline"),
    "DEV_INVALID_STATE": ErrorSpec(409, False, "device state does not allow this operation"),
    "TAG_NOT_FOUND": ErrorSpec(404, False, "device tag not found"),
    # 目录删除：被引用时拒绝删除，避免产生悬挂引用
    "VENDOR_NOT_FOUND": ErrorSpec(404, False, "vendor not found"),
    "VENDOR_IN_USE": ErrorSpec(409, False, "vendor is referenced by device models"),
    "DEVICE_MODEL_NOT_FOUND": ErrorSpec(404, False, "device model not found"),
    "DEVICE_MODEL_IN_USE": ErrorSpec(409, False, "device model is referenced by devices"),
    "MODEL_NOT_FOUND": ErrorSpec(404, False, "model definition not found"),
    "MODEL_IN_USE": ErrorSpec(409, False, "model version is published or referenced"),
    "TENANT_NOT_FOUND": ErrorSpec(404, False, "tenant not found"),
    "TENANT_IN_USE": ErrorSpec(409, False, "tenant still owns devices"),
    "EDGE_NOT_FOUND": ErrorSpec(404, False, "edge agent not found"),
    "DRV_LOAD_FAILED": ErrorSpec(500, True, "driver load failed"),
    "DRV_UNSUPPORTED": ErrorSpec(400, False, "driver or platform unsupported"),
    "DRV_SIGNATURE_INVALID": ErrorSpec(400, False, "driver signature invalid"),
    # 南向协议网关（《05》§1.2、§4.4；《04》§3.6）
    "GW_NOT_FOUND": ErrorSpec(404, False, "gateway not found"),
    "GW_DUPLICATE": ErrorSpec(409, False, "gateway name duplicated"),
    "GW_PROTOCOL_UNSUPPORTED": ErrorSpec(400, False, "gateway protocol unsupported"),
    "GW_CONFIG_INVALID": ErrorSpec(422, False, "gateway config invalid"),
    "GW_POINT_INVALID": ErrorSpec(422, False, "gateway point mapping invalid"),
    "GW_CONNECTION_FAILED": ErrorSpec(503, True, "gateway connection failed"),
    "GW_TIMEOUT": ErrorSpec(504, True, "gateway operation timed out"),
    "GW_DECODE_FAILED": ErrorSpec(422, False, "gateway frame decode failed"),
    "GW_ENCODE_FAILED": ErrorSpec(422, False, "gateway command encode failed"),
    "GW_NOT_RUNNING": ErrorSpec(409, False, "gateway is not running"),
    "GW_ALREADY_RUNNING": ErrorSpec(409, False, "gateway is already running"),
    "GW_INVALID_STATE": ErrorSpec(409, False, "gateway state transition invalid"),
    "MAP_RULE_MISSING": ErrorSpec(422, False, "mapping rule missing"),
    "MAP_TYPE_MISMATCH": ErrorSpec(422, False, "mapping type mismatch"),
    "MAP_ENUM_UNKNOWN": ErrorSpec(422, False, "mapping enum unknown"),
    "MAPPING_CONFLICT": ErrorSpec(409, False, "mapping version or scope conflict"),
    "CMD_TIMEOUT": ErrorSpec(504, True, "command timed out"),
    "CMD_DUPLICATE": ErrorSpec(409, False, "idempotency key duplicated"),
    "CMD_OFFLINE": ErrorSpec(409, True, "device offline"),
    "CMD_REJECTED": ErrorSpec(409, False, "command rejected"),
    "CMD_EXPIRED": ErrorSpec(410, False, "command expired"),
    "CMD_REPLY_INVALID": ErrorSpec(400, False, "command reply invalid"),
    "CMD_NOT_FOUND": ErrorSpec(404, False, "command not found"),
    "CMD_REPLY_NOT_FOUND": ErrorSpec(404, False, "command reply not found"),
    "EVT_SCHEMA_INVALID": ErrorSpec(422, False, "event schema invalid"),
    "EVT_PAYLOAD_TOO_LARGE": ErrorSpec(413, False, "event payload too large"),
    # 事件死信查询与重放（《05》§1.9）
    "DLQ_NOT_FOUND": ErrorSpec(404, False, "dead letter not found"),
    "DLQ_NOT_REPLAYABLE": ErrorSpec(409, False, "dead letter is not replayable"),
    "DLQ_REPLAY_CONFLICT": ErrorSpec(409, True, "dead letter replay already in progress"),
    "DLQ_REPLAY_FAILED": ErrorSpec(502, True, "dead letter replay delivery failed"),
    # 北向入站 Webhook（《05》§1.11）：业务系统反向推送与幂等接收
    "INBOUND_WEBHOOK_NOT_FOUND": ErrorSpec(404, False, "inbound webhook not found"),
    "INBOUND_WEBHOOK_NAME_CONFLICT": ErrorSpec(409, False, "inbound webhook name duplicated"),
    "INBOUND_WEBHOOK_DISABLED": ErrorSpec(403, False, "inbound webhook is disabled"),
    "INBOUND_SIGNATURE_INVALID": ErrorSpec(401, False, "inbound webhook signature invalid"),
    "INBOUND_TIMESTAMP_INVALID": ErrorSpec(401, False, "inbound webhook timestamp invalid"),
    "INBOUND_REPLAY_DETECTED": ErrorSpec(401, False, "inbound webhook nonce replayed"),
    "INBOUND_IDEMPOTENCY_KEY_REQUIRED": ErrorSpec(400, False, "inbound idempotency key required"),
    "INBOUND_IDEMPOTENCY_CONFLICT": ErrorSpec(409, False, "idempotency key reused with different payload"),
    "INBOUND_PAYLOAD_INVALID": ErrorSpec(422, False, "inbound webhook payload invalid"),
    "INBOUND_PAYLOAD_TOO_LARGE": ErrorSpec(413, False, "inbound webhook payload too large"),
    "INBOUND_DELIVERY_NOT_FOUND": ErrorSpec(404, False, "inbound webhook delivery not found"),
    "QUERY_TIMEOUT": ErrorSpec(504, True, "query timed out"),
    "EXPORT_LIMIT_EXCEEDED": ErrorSpec(429, True, "export limit exceeded"),
    "EXPORT_NOT_FOUND": ErrorSpec(404, False, "export task not found"),
    "EXPORT_INVALID_STATE": ErrorSpec(409, False, "export task state does not allow this operation"),
    "CELL_MIGRATING": ErrorSpec(503, True, "cell migrating"),
    "CELL_STALE_EPOCH": ErrorSpec(409, False, "stale epoch write rejected"),
    "SCALE_BACKPRESSURE": ErrorSpec(429, True, "overloaded"),
    "SYS_DEPENDENCY_UNAVAILABLE": ErrorSpec(503, True, "dependency unavailable"),
    # 未捕获异常的唯一兜底码；不对外承诺业务语义，需在 OpenAPI 登记。
    "INTERNAL_ERROR": ErrorSpec(500, False, "internal error"),
}


class ErrorCode(StrEnum):
    AUTH_INVALID_TOKEN = "AUTH_INVALID_TOKEN"
    AUTH_CACHE_MISS = "AUTH_CACHE_MISS"
    CREDENTIAL_NOT_FOUND = "CREDENTIAL_NOT_FOUND"
    CREDENTIAL_INVALID_STATE = "CREDENTIAL_INVALID_STATE"
    FORBIDDEN = "FORBIDDEN"
    TENANT_MISMATCH = "TENANT_MISMATCH"
    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    TENANT_QUOTA_EXCEEDED = "TENANT_QUOTA_EXCEEDED"
    DEV_NOT_FOUND = "DEV_NOT_FOUND"
    DEV_DUPLICATE = "DEV_DUPLICATE"
    DEV_OFFLINE = "DEV_OFFLINE"
    DEV_INVALID_STATE = "DEV_INVALID_STATE"
    TAG_NOT_FOUND = "TAG_NOT_FOUND"
    VENDOR_NOT_FOUND = "VENDOR_NOT_FOUND"
    VENDOR_IN_USE = "VENDOR_IN_USE"
    DEVICE_MODEL_NOT_FOUND = "DEVICE_MODEL_NOT_FOUND"
    DEVICE_MODEL_IN_USE = "DEVICE_MODEL_IN_USE"
    MODEL_NOT_FOUND = "MODEL_NOT_FOUND"
    MODEL_IN_USE = "MODEL_IN_USE"
    TENANT_NOT_FOUND = "TENANT_NOT_FOUND"
    TENANT_IN_USE = "TENANT_IN_USE"
    EDGE_NOT_FOUND = "EDGE_NOT_FOUND"
    DRV_LOAD_FAILED = "DRV_LOAD_FAILED"
    DRV_UNSUPPORTED = "DRV_UNSUPPORTED"
    DRV_SIGNATURE_INVALID = "DRV_SIGNATURE_INVALID"
    GW_NOT_FOUND = "GW_NOT_FOUND"
    GW_DUPLICATE = "GW_DUPLICATE"
    GW_PROTOCOL_UNSUPPORTED = "GW_PROTOCOL_UNSUPPORTED"
    GW_CONFIG_INVALID = "GW_CONFIG_INVALID"
    GW_POINT_INVALID = "GW_POINT_INVALID"
    GW_CONNECTION_FAILED = "GW_CONNECTION_FAILED"
    GW_TIMEOUT = "GW_TIMEOUT"
    GW_DECODE_FAILED = "GW_DECODE_FAILED"
    GW_ENCODE_FAILED = "GW_ENCODE_FAILED"
    GW_NOT_RUNNING = "GW_NOT_RUNNING"
    GW_ALREADY_RUNNING = "GW_ALREADY_RUNNING"
    GW_INVALID_STATE = "GW_INVALID_STATE"
    MAP_RULE_MISSING = "MAP_RULE_MISSING"
    MAP_TYPE_MISMATCH = "MAP_TYPE_MISMATCH"
    MAP_ENUM_UNKNOWN = "MAP_ENUM_UNKNOWN"
    MAPPING_CONFLICT = "MAPPING_CONFLICT"
    CMD_TIMEOUT = "CMD_TIMEOUT"
    CMD_DUPLICATE = "CMD_DUPLICATE"
    CMD_OFFLINE = "CMD_OFFLINE"
    CMD_REJECTED = "CMD_REJECTED"
    CMD_EXPIRED = "CMD_EXPIRED"
    CMD_REPLY_INVALID = "CMD_REPLY_INVALID"
    CMD_NOT_FOUND = "CMD_NOT_FOUND"
    CMD_REPLY_NOT_FOUND = "CMD_REPLY_NOT_FOUND"
    EVT_SCHEMA_INVALID = "EVT_SCHEMA_INVALID"
    EVT_PAYLOAD_TOO_LARGE = "EVT_PAYLOAD_TOO_LARGE"
    DLQ_NOT_FOUND = "DLQ_NOT_FOUND"
    DLQ_NOT_REPLAYABLE = "DLQ_NOT_REPLAYABLE"
    DLQ_REPLAY_CONFLICT = "DLQ_REPLAY_CONFLICT"
    DLQ_REPLAY_FAILED = "DLQ_REPLAY_FAILED"
    INBOUND_WEBHOOK_NOT_FOUND = "INBOUND_WEBHOOK_NOT_FOUND"
    INBOUND_WEBHOOK_NAME_CONFLICT = "INBOUND_WEBHOOK_NAME_CONFLICT"
    INBOUND_WEBHOOK_DISABLED = "INBOUND_WEBHOOK_DISABLED"
    INBOUND_SIGNATURE_INVALID = "INBOUND_SIGNATURE_INVALID"
    INBOUND_TIMESTAMP_INVALID = "INBOUND_TIMESTAMP_INVALID"
    INBOUND_REPLAY_DETECTED = "INBOUND_REPLAY_DETECTED"
    INBOUND_IDEMPOTENCY_KEY_REQUIRED = "INBOUND_IDEMPOTENCY_KEY_REQUIRED"
    INBOUND_IDEMPOTENCY_CONFLICT = "INBOUND_IDEMPOTENCY_CONFLICT"
    INBOUND_PAYLOAD_INVALID = "INBOUND_PAYLOAD_INVALID"
    INBOUND_PAYLOAD_TOO_LARGE = "INBOUND_PAYLOAD_TOO_LARGE"
    INBOUND_DELIVERY_NOT_FOUND = "INBOUND_DELIVERY_NOT_FOUND"
    QUERY_TIMEOUT = "QUERY_TIMEOUT"
    EXPORT_LIMIT_EXCEEDED = "EXPORT_LIMIT_EXCEEDED"
    EXPORT_NOT_FOUND = "EXPORT_NOT_FOUND"
    EXPORT_INVALID_STATE = "EXPORT_INVALID_STATE"
    CELL_MIGRATING = "CELL_MIGRATING"
    CELL_STALE_EPOCH = "CELL_STALE_EPOCH"
    SCALE_BACKPRESSURE = "SCALE_BACKPRESSURE"
    SYS_DEPENDENCY_UNAVAILABLE = "SYS_DEPENDENCY_UNAVAILABLE"
    INTERNAL_ERROR = "INTERNAL_ERROR"


class AppError(Exception):
    """业务异常：只携带稳定错误码，不做静默兜底。"""

    def __init__(
        self,
        code: ErrorCode | str,
        message: str | None = None,
        *,
        details: dict[str, Any] | None = None,
        headers: dict[str, str] | None = None,
    ) -> None:
        self.code = code.value if isinstance(code, ErrorCode) else code
        spec = ERROR_SPECS.get(self.code)
        if spec is None:
            raise ValueError(f"未登记的错误码: {self.code}")
        self.spec = spec
        self.message = message or spec.default_message
        self.details = details or {}
        self.headers = headers or {}
        super().__init__(self.message)

    @property
    def http_status(self) -> int:
        return self.spec.http_status

    @property
    def retryable(self) -> bool:
        return self.spec.retryable

    def body(self, request_id: str) -> dict[str, Any]:
        return {
            "code": self.code,
            "message": self.message,
            "requestId": request_id,
            "details": self.details,
        }


class DependencyUnavailable(AppError):
    def __init__(self, dependency: str, reason: str) -> None:
        super().__init__(
            ErrorCode.SYS_DEPENDENCY_UNAVAILABLE,
            f"{dependency} unavailable",
            details={"dependency": dependency, "reason": reason},
        )


@dataclass
class ErrorEnvelope:
    code: str
    message: str
    request_id: str
    details: dict[str, Any] = field(default_factory=dict)
