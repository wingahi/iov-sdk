"""edge-agent：本地协议接入、磁盘 spool、过滤/阈值告警与补传（《05》§1.12）。

spool 默认上限 7 天或磁盘 20%；队列满时按优先级丢弃低优先级遥测，
告警/关键事件优先保留；补传按 deviceId 保序，eventId 去重。
"""

from iov_sdk.modules.edge.agent import EdgeAgent, ThresholdRule
from iov_sdk.modules.edge.spool import PRIORITY, DiskSpool, SpoolEntry

__all__ = ["PRIORITY", "DiskSpool", "EdgeAgent", "SpoolEntry", "ThresholdRule"]
