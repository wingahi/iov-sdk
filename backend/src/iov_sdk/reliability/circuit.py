"""熔断器：错误率 20%、P99 500 ms、连续失败 5 次触发；半开 30 s；恢复滞回 60 s。"""

from __future__ import annotations

import time
from collections import deque
from enum import StrEnum


class DepState(StrEnum):
    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN"
    OPEN = "OPEN"


class CircuitBreaker:
    def __init__(
        self,
        name: str,
        *,
        failure_threshold: int = 5,
        error_rate_threshold: float = 0.2,
        latency_threshold_ms: float = 500.0,
        window_size: int = 100,
        open_seconds: float = 30.0,
        recovery_seconds: float = 60.0,
    ) -> None:
        self.name = name
        self.state = DepState.CLOSED
        self._failure_threshold = failure_threshold
        self._error_rate_threshold = error_rate_threshold
        self._latency_threshold_ms = latency_threshold_ms
        self._window: deque[tuple[bool, float]] = deque(maxlen=window_size)
        self._consecutive_failures = 0
        self._open_seconds = open_seconds
        self._recovery_seconds = recovery_seconds
        self._opened_at: float = 0.0
        self._healthy_since: float | None = None

    def allow(self) -> bool:
        now = time.time()
        if self.state is DepState.OPEN:
            if now - self._opened_at >= self._open_seconds:
                self.state = DepState.HALF_OPEN
                return True
            return False
        return True

    def record(self, *, success: bool, latency_ms: float = 0.0) -> DepState:
        now = time.time()
        self._window.append((success, latency_ms))
        if success:
            self._consecutive_failures = 0
            if self.state is DepState.HALF_OPEN:
                if self._healthy_since is None:
                    self._healthy_since = now
                if now - self._healthy_since >= self._recovery_seconds:
                    self.state = DepState.CLOSED
                    self._healthy_since = None
                    self._window.clear()
            return self.state

        self._consecutive_failures += 1
        self._healthy_since = None
        error_rate = sum(1 for ok, _ in self._window if not ok) / max(len(self._window), 1)
        latencies = sorted(latency for _, latency in self._window)
        p99 = latencies[min(len(latencies) - 1, int(len(latencies) * 0.99))] if latencies else 0.0
        if (
            self.state is DepState.HALF_OPEN
            or self._consecutive_failures >= self._failure_threshold
            or error_rate >= self._error_rate_threshold
            or p99 >= self._latency_threshold_ms
        ):
            self.state = DepState.OPEN
            self._opened_at = now
        return self.state

    def force_open(self) -> None:
        self.state = DepState.OPEN
        self._opened_at = time.time()

    def force_closed(self) -> None:
        self.state = DepState.CLOSED
        self._window.clear()
        self._consecutive_failures = 0
        self._healthy_since = None

    @property
    def state_code(self) -> int:
        return {DepState.CLOSED: 0, DepState.HALF_OPEN: 1, DepState.OPEN: 2}[self.state]
