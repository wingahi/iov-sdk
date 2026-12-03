"""W3C traceparent 传播与上下文恢复（《05》§1.14）。"""

from __future__ import annotations

import os
import re
import secrets

from iov_sdk.kernel import trace_id_ctx

_TRACEPARENT_RE = re.compile(r"^([0-9a-f]{2})-([0-9a-f]{32})-([0-9a-f]{16})-([0-9a-f]{2})$")


def parse_traceparent(value: str | None) -> tuple[str, str, str] | None:
    if not value:
        return None
    match = _TRACEPARENT_RE.match(value.strip())
    if not match:
        return None
    version, trace_id, span_id, flags = match.groups()
    if version == "ff":
        return None
    return trace_id, span_id, flags


def new_traceparent() -> str:
    trace_id = secrets.token_hex(16)
    span_id = secrets.token_hex(8)
    trace_id_ctx.set(trace_id)
    return f"00-{trace_id}-{span_id}-01"


def trace_id_from(value: str | None) -> str:
    parsed = parse_traceparent(value)
    if parsed is None:
        return new_traceparent().split("-")[1]
    trace_id_ctx.set(parsed[0])
    return parsed[0]


def current_traceparent() -> str:
    trace_id = trace_id_ctx.get() or os.urandom(16).hex()
    span_id = os.urandom(8).hex()
    return f"00-{trace_id}-{span_id}-01"
