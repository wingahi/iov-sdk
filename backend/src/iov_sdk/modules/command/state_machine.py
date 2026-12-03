"""指令状态机：转移表、回执映射与优先级合并（《05》§1.7）。"""

from __future__ import annotations

from iov_sdk.kernel.errors import AppError, ErrorCode

TERMINAL_STATES = frozenset(
    {"SUCCEEDED", "REJECTED", "FAILED", "EXPIRED", "TIMEOUT", "CANCELED"}
)

STATE_RANK = {
    "CREATED": 0,
    "QUEUED": 1,
    "SENT": 2,
    "ACKED": 3,
    "RUNNING": 4,
}

REPLY_TO_STATE = {
    "accepted": "ACKED",
    "running": "RUNNING",
    "succeeded": "SUCCEEDED",
    "failed": "FAILED",
    "timeout": "TIMEOUT",
    "rejected": "REJECTED",
    "expired": "EXPIRED",
    "canceled": "CANCELED",
}

ALLOWED: dict[str, frozenset[str]] = {
    "CREATED": frozenset({"QUEUED"}),
    "QUEUED": frozenset({"SENT", "REJECTED", "EXPIRED", "CANCELED", "QUEUED"}),
    "SENT": frozenset(
        {"ACKED", "REJECTED", "FAILED", "TIMEOUT", "CANCELED", "QUEUED"}
    ),
    "ACKED": frozenset({"RUNNING", "REJECTED", "FAILED", "TIMEOUT", "CANCELED", "QUEUED"}),
    "RUNNING": frozenset({"SUCCEEDED", "REJECTED", "FAILED", "TIMEOUT", "CANCELED", "QUEUED"}),
}

REPLY_RANK = {"SENT": 2, "ACKED": 3, "RUNNING": 4}


def is_terminal(state: str) -> bool:
    return state in TERMINAL_STATES


def map_reply(reply_state: str) -> str:
    target = REPLY_TO_STATE.get(reply_state)
    if target is None:
        raise AppError(
            ErrorCode.INVALID_ARGUMENT,
            "未知回执状态",
            details={"state": reply_state},
        )
    return target


def next_state(current: str, target: str) -> str | None:
    """按状态机与优先级返回应迁移到的状态；None 表示无需变更。"""
    if is_terminal(current):
        return None
    if target in TERMINAL_STATES:
        return target
    if current in ALLOWED and target in ALLOWED[current]:
        if STATE_RANK.get(target, -1) >= STATE_RANK.get(current, -1):
            return target
    return None


def assert_transition(current: str, target: str) -> None:
    if current in ALLOWED and target in ALLOWED[current]:
        return
    raise AppError(
        ErrorCode.DEV_INVALID_STATE,
        f"非法指令状态转移 {current} -> {target}",
        details={"from": current, "to": target},
    )
