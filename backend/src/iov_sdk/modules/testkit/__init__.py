"""testkit：映射回放、SPI 合约检查与设备模拟（《05》§1.15，仅测试环境使用）。"""

from iov_sdk.modules.testkit.replay import (
    MappingReplayReport,
    replay_mapping,
    simulate_telemetry,
)

__all__ = ["MappingReplayReport", "replay_mapping", "simulate_telemetry"]
