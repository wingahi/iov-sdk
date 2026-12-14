"""edge-agent：本地协议接入、磁盘 spool、过滤/阈值告警与补传（《05》§1.12）。

spool 默认上限 7 天或磁盘 20%；队列满时按优先级丢弃低优先级遥测，
告警/关键事件优先保留；补传按本地接收顺序 FIFO 保证同一 deviceId 保序，
eventId 持久化去重。本地归一支持单位换算与设备时间（秒/毫秒/微秒/纳秒、ISO 8601）。
"""

from iov_sdk.modules.edge.agent import (
    EdgeAgent,
    ThresholdRule,
    normalize_timestamp,
)
from iov_sdk.modules.edge.spool import PRIORITY, DiskSpool, SpoolEntry
from iov_sdk.modules.edge.units import convert, convert_fields, normalize_unit

__all__ = [
    "PRIORITY",
    "DiskSpool",
    "EdgeAgent",
    "SpoolEntry",
    "ThresholdRule",
    "convert",
    "convert_fields",
    "normalize_timestamp",
    "normalize_unit",
]
