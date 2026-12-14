"""降级管理：L0~L3 等级与能力矩阵（《05》§5.1 R-01）。"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import StrEnum

from iov_sdk.reliability.circuit import CircuitBreaker, DepState


class DegradeLevel(StrEnum):
    L0_NORMAL = "L0"
    L1_READ_DEGRADED = "L1"
    L2_WRITE_DEGRADED = "L2"
    L3_SAFE_MODE = "L3"


_LEVEL_RANK = {
    DegradeLevel.L0_NORMAL: 0,
    DegradeLevel.L1_READ_DEGRADED: 1,
    DegradeLevel.L2_WRITE_DEGRADED: 2,
    DegradeLevel.L3_SAFE_MODE: 3,
}

# 能力矩阵：capability -> {level: allowed}
CAPABILITY_MATRIX: dict[str, dict[str, bool]] = {
    "ingest": {"L0": True, "L1": True, "L2": True, "L3": True},
    "alarm": {"L0": True, "L1": True, "L2": True, "L3": True},
    "query": {"L0": True, "L1": True, "L2": True, "L3": False},
    "command": {"L0": True, "L1": True, "L2": False, "L3": False},
    "config_change": {"L0": True, "L1": False, "L2": False, "L3": False},
    "register": {"L0": True, "L1": True, "L2": False, "L3": False},
}


@dataclass
class DegradeState:
    level: DegradeLevel
    open_deps: list[str] = field(default_factory=list)
    version: int = 1
    updated_at: float = field(default_factory=time.time)

    def allows(self, capability: str) -> bool:
        row = CAPABILITY_MATRIX.get(capability)
        if row is None:
            return False
        return row[self.level.value]


class DegradationManager:
    def __init__(self, breakers: dict[str, CircuitBreaker] | None = None) -> None:
        self.breakers = breakers or {
            name: CircuitBreaker(name)
            for name in ("router", "auth", "redis", "citus", "config", "clickhouse", "redpanda")
        }
        self.state = DegradeState(DegradeLevel.L0_NORMAL)
        self._expected: DegradeLevel | None = None

    def evaluate(self) -> DegradeState:
        open_deps = [name for name, breaker in self.breakers.items() if breaker.state is DepState.OPEN]
        level = DegradeLevel.L0_NORMAL
        if any(dep in open_deps for dep in ("router", "auth", "redis")):
            level = DegradeLevel.L1_READ_DEGRADED
        if any(dep in open_deps for dep in ("citus", "config")) or len(open_deps) >= 3:
            level = DegradeLevel.L2_WRITE_DEGRADED
        if "clickhouse" in open_deps and level is DegradeLevel.L0_NORMAL:
            level = DegradeLevel.L1_READ_DEGRADED
        if "redpanda" in open_deps:
            level = DegradeLevel.L3_SAFE_MODE
        if self._expected is not None and _LEVEL_RANK[self._expected] > _LEVEL_RANK[level]:
            level = self._expected
        if level is not self.state.level or open_deps != self.state.open_deps:
            self.state = DegradeState(
                level=level,
                open_deps=open_deps,
                version=self.state.version + 1,
                updated_at=time.time(),
            )
        return self.state

    def set_expected(self, level: DegradeLevel | None) -> None:
        """控制面可下发期望等级，但不强求全局强一致。"""
        self._expected = level

    def allows(self, capability: str) -> bool:
        return self.evaluate().allows(capability)
