"""command-service：指令状态机（《05》§1.7）。

creATES → QUEUED → SENT → ACKED → RUNNING → SUCCEEDED；另有 REJECTED/FAILED/EXPIRED/TIMEOUT/CANCELED
终态。乱序回执按优先级合并；迟到回执不改终态，只记 ``late_reply``。
"""

from iov_sdk.modules.command.service import CommandService
from iov_sdk.modules.command.state_machine import (
    REPLY_TO_STATE,
    STATE_RANK,
    TERMINAL_STATES,
    is_terminal,
    map_reply,
    next_state,
)

__all__ = [
    "CommandService",
    "REPLY_TO_STATE",
    "STATE_RANK",
    "TERMINAL_STATES",
    "is_terminal",
    "map_reply",
    "next_state",
]
