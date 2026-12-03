"""内核：ID、时间、分页、semver、哈希与租户上下文。"""

from __future__ import annotations

import base64
import hashlib
import json
import re
import secrets
import threading
import time
import uuid
from contextvars import ContextVar
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode

# ---------------------------------------------------------------------------
# UUIDv7（RFC 9562）：时间有序，同一毫秒内单调递增
# ---------------------------------------------------------------------------

_UUID7_LOCK = threading.Lock()
_UUID7_LAST_MS = 0
_UUID7_SEQ = 0


def uuid7() -> uuid.UUID:
    global _UUID7_LAST_MS, _UUID7_SEQ
    with _UUID7_LOCK:
        now_ms = int(time.time() * 1000)
        if now_ms == _UUID7_LAST_MS:
            _UUID7_SEQ = (_UUID7_SEQ + 1) & 0x0FFF
            if _UUID7_SEQ == 0:
                now_ms += 1
                _UUID7_LAST_MS = now_ms
        else:
            _UUID7_SEQ = secrets.randbelow(0x1000)
            _UUID7_LAST_MS = now_ms
        seq = _UUID7_SEQ
    rand_b = secrets.token_bytes(8)
    raw = bytearray(16)
    raw[0:6] = now_ms.to_bytes(6, "big")
    raw[6] = 0x70 | (seq >> 8)
    raw[7] = seq & 0xFF
    raw[8] = 0x80 | (rand_b[0] & 0x3F)
    raw[9:16] = rand_b[1:8]
    return uuid.UUID(bytes=bytes(raw))


def uuid7_str() -> str:
    return str(uuid7())


# ---------------------------------------------------------------------------
# 时间
# ---------------------------------------------------------------------------


def utcnow() -> datetime:
    return datetime.now(UTC)


def iso(dt: datetime) -> str:
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def cursor_time(dt: datetime) -> str:
    """游标时间需保留微秒，避免毫秒截断导致同批写入数据分页丢行。"""
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    return dt.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


# ---------------------------------------------------------------------------
# semver
# ---------------------------------------------------------------------------

_SEMVER_RE = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-([0-9A-Za-z.-]+))?$")


def parse_semver(value: str) -> tuple[int, int, int, str]:
    match = _SEMVER_RE.match(value.strip())
    if not match:
        raise AppError(ErrorCode.INVALID_ARGUMENT, f"非法 semver: {value}", details={"value": value})
    return int(match.group(1)), int(match.group(2)), int(match.group(3)), match.group(4) or ""


def compare_semver(left: str, right: str) -> int:
    l_major, l_minor, l_patch, l_pre = parse_semver(left)
    r_major, r_minor, r_patch, r_pre = parse_semver(right)
    if (l_major, l_minor, l_patch) != (r_major, r_minor, r_patch):
        return 1 if (l_major, l_minor, l_patch) > (r_major, r_minor, r_patch) else -1
    if l_pre == r_pre:
        return 0
    if not l_pre:
        return 1
    if not r_pre:
        return -1
    return 1 if l_pre > r_pre else -1


def in_version_range(version: str, expression: str) -> bool:
    """支持 ">=4.1 <5.0"、"4.1.0"、"*" 形式的兼容矩阵。"""
    expression = expression.strip()
    if expression in ("", "*"):
        return True
    parts = expression.split()
    if len(parts) == 1 and not parts[0][0] in "<>=~^":
        return compare_semver(version, _normalize_partial(parts[0])) == 0
    for part in parts:
        match = re.match(r"^(>=|<=|>|<|=)?(\d+(?:\.\d+){0,2})$", part)
        if not match:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                f"非法版本范围: {part}",
                details={"expression": expression},
            )
        op = match.group(1) or "="
        target = _normalize_partial(match.group(2))
        cmp = compare_semver(version, target)
        if op == ">=" and cmp < 0:
            return False
        if op == ">" and cmp <= 0:
            return False
        if op == "<=" and cmp > 0:
            return False
        if op == "<" and cmp >= 0:
            return False
        if op == "=" and cmp != 0:
            return False
    return True


def _normalize_partial(value: str) -> str:
    segments = value.split(".")
    while len(segments) < 3:
        segments.append("0")
    return ".".join(segments)


# ---------------------------------------------------------------------------
# 哈希 / 路由
# ---------------------------------------------------------------------------


def hash64(value: str) -> int:
    digest = hashlib.blake2b(value.encode("utf-8"), digest_size=8).digest()
    return int.from_bytes(digest, "big")


def stable_ratio(value: str) -> float:
    return hash64(value) / float(2**64)


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


# ---------------------------------------------------------------------------
# 游标分页
# ---------------------------------------------------------------------------


def encode_cursor(payload: dict[str, Any]) -> str:
    raw = json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def decode_cursor(cursor: str | None) -> dict[str, Any] | None:
    if not cursor:
        return None
    padded = cursor + "=" * (-len(cursor) % 4)
    try:
        raw = base64.urlsafe_b64decode(padded.encode("ascii"))
        data = json.loads(raw)
    except (ValueError, json.JSONDecodeError) as exc:
        raise AppError(ErrorCode.INVALID_ARGUMENT, "非法游标", details={"cursor": cursor}) from exc
    if not isinstance(data, dict):
        raise AppError(ErrorCode.INVALID_ARGUMENT, "非法游标", details={"cursor": cursor})
    return data


def parse_cursor_time(value: Any) -> datetime:
    """把游标中的 ISO 时间字符串还原为带时区 datetime，供 asyncpg timestamptz 参数使用。"""
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, str):
        try:
            parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError as exc:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT, "非法游标时间", details={"value": value}
            ) from exc
    else:
        raise AppError(ErrorCode.INVALID_ARGUMENT, "非法游标时间", details={"value": value})
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return parsed


def page_size(limit: int | None, default: int = 100, maximum: int = 1000) -> int:
    if limit is None:
        return default
    if limit < 1 or limit > maximum:
        raise AppError(
            ErrorCode.INVALID_ARGUMENT,
            f"limit 必须在 1~{maximum}",
            details={"limit": limit},
        )
    return limit


# ---------------------------------------------------------------------------
# 请求上下文
# ---------------------------------------------------------------------------

request_id_ctx: ContextVar[str] = ContextVar("request_id", default="")
trace_id_ctx: ContextVar[str] = ContextVar("trace_id", default="")
tenant_id_ctx: ContextVar[str] = ContextVar("tenant_id", default="")
actor_ctx: ContextVar[str] = ContextVar("actor", default="")


@dataclass(frozen=True)
class Principal:
    subject: str
    tenant_id: str
    roles: frozenset[str] = field(default_factory=frozenset)
    scopes: frozenset[str] = field(default_factory=frozenset)
    auth_method: str = "jwt"
    session_id: str = ""

    def has_scope(self, scope: str) -> bool:
        return "*" in self.scopes or scope in self.scopes


class Role:
    PLATFORM_ADMIN = "platform_admin"
    TENANT_ADMIN = "tenant_admin"
    PLATFORM_OPS = "platform_ops"
    VENDOR = "vendor"
    BUSINESS_DEV = "business_dev"
    AUDITOR = "auditor"
    READONLY = "readonly"


ALL_ROLES = {
    Role.PLATFORM_ADMIN,
    Role.TENANT_ADMIN,
    Role.PLATFORM_OPS,
    Role.VENDOR,
    Role.BUSINESS_DEV,
    Role.AUDITOR,
    Role.READONLY,
}
