"""稳定错误码与统一错误语义（对应《05-详细设计》§0.3、§4.3、§4.7）。"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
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
    "FORBIDDEN": ErrorSpec(403, False, "permission denied"),
    "TENANT_MISMATCH": ErrorSpec(403, False, "cross-tenant access denied"),
    "INVALID_ARGUMENT": ErrorSpec(400, False, "invalid argument"),
    "TENANT_QUOTA_EXCEEDED": ErrorSpec(429, True, "tenant quota exceeded"),
    "DEV_NOT_FOUND": ErrorSpec(404, False, "device not found"),
    "DEV_DUPLICATE": ErrorSpec(409, False, "device duplicate"),
    "DEV_OFFLINE": ErrorSpec(409, True, "device offline"),
    "DEV_INVALID_STATE": ErrorSpec(409, False, "device state does not allow this operation"),
    "DRV_LOAD_FAILED": ErrorSpec(500, True, "driver load failed"),
    "DRV_UNSUPPORTED": ErrorSpec(400, False, "driver or platform unsupported"),
    "DRV_SIGNATURE_INVALID": ErrorSpec(400, False, "driver signature invalid"),
    "MAP_RULE_MISSING": ErrorSpec(422, False, "mapping rule missing"),
    "MAP_TYPE_MISMATCH": ErrorSpec(422, False, "mapping type mismatch"),
    "MAP_ENUM_UNKNOWN": ErrorSpec(422, False, "mapping enum unknown"),
    "MAPPING_CONFLICT": ErrorSpec(409, False, "mapping version or scope conflict"),
    "CMD_TIMEOUT": ErrorSpec(504, True, "command timed out"),
    "CMD_DUPLICATE": ErrorSpec(409, False, "idempotency key duplicated"),
    "CMD_OFFLINE": ErrorSpec(409, True, "device offline"),
    "CMD_REJECTED": ErrorSpec(409, False, "command rejected"),
    "CMD_EXPIRED": ErrorSpec(410, False, "command expired"),
    "EVT_SCHEMA_INVALID": ErrorSpec(422, False, "event schema invalid"),
    "QUERY_TIMEOUT": ErrorSpec(504, True, "query timed out"),
    "EXPORT_LIMIT_EXCEEDED": ErrorSpec(429, True, "export limit exceeded"),
    "CELL_MIGRATING": ErrorSpec(503, True, "cell migrating"),
    "CELL_STALE_EPOCH": ErrorSpec(409, False, "stale epoch write rejected"),
    "SCALE_BACKPRESSURE": ErrorSpec(429, True, "overloaded"),
    "SYS_DEPENDENCY_UNAVAILABLE": ErrorSpec(503, True, "dependency unavailable"),
    # 未捕获异常的唯一兜底码；不对外承诺业务语义，需在 OpenAPI 登记。
    "INTERNAL_ERROR": ErrorSpec(500, False, "internal error"),
}


class ErrorCode(str, Enum):
    AUTH_INVALID_TOKEN = "AUTH_INVALID_TOKEN"
    AUTH_CACHE_MISS = "AUTH_CACHE_MISS"
    FORBIDDEN = "FORBIDDEN"
    TENANT_MISMATCH = "TENANT_MISMATCH"
    INVALID_ARGUMENT = "INVALID_ARGUMENT"
    TENANT_QUOTA_EXCEEDED = "TENANT_QUOTA_EXCEEDED"
    DEV_NOT_FOUND = "DEV_NOT_FOUND"
    DEV_DUPLICATE = "DEV_DUPLICATE"
    DEV_OFFLINE = "DEV_OFFLINE"
    DEV_INVALID_STATE = "DEV_INVALID_STATE"
    DRV_LOAD_FAILED = "DRV_LOAD_FAILED"
    DRV_UNSUPPORTED = "DRV_UNSUPPORTED"
    DRV_SIGNATURE_INVALID = "DRV_SIGNATURE_INVALID"
    MAP_RULE_MISSING = "MAP_RULE_MISSING"
    MAP_TYPE_MISMATCH = "MAP_TYPE_MISMATCH"
    MAP_ENUM_UNKNOWN = "MAP_ENUM_UNKNOWN"
    MAPPING_CONFLICT = "MAPPING_CONFLICT"
    CMD_TIMEOUT = "CMD_TIMEOUT"
    CMD_DUPLICATE = "CMD_DUPLICATE"
    CMD_OFFLINE = "CMD_OFFLINE"
    CMD_REJECTED = "CMD_REJECTED"
    CMD_EXPIRED = "CMD_EXPIRED"
    EVT_SCHEMA_INVALID = "EVT_SCHEMA_INVALID"
    QUERY_TIMEOUT = "QUERY_TIMEOUT"
    EXPORT_LIMIT_EXCEEDED = "EXPORT_LIMIT_EXCEEDED"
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
