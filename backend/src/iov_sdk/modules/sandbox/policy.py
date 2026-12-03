"""沙箱策略：进程/资源/网络/设备访问限制与连续崩溃熔断。

平台核心不链接厂商二进制；驱动以 OCI 容器运行，通过版本化 IPC 交互。
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field

from iov_sdk.contracts.governance import DriverManifest
from iov_sdk.kernel.errors import AppError, ErrorCode

_MEMORY_RE = re.compile(r"^(\d+)(Mi|Gi)$")
_CPU_RE = re.compile(r"^(\d+(?:\.\d+)?)$")


@dataclass(frozen=True)
class ResourcePolicy:
    max_cpu: float = 4.0
    max_memory_mib: int = 4096
    max_open_files: int = 4096
    max_threads: int = 512
    crash_threshold: int = 5


@dataclass
class CrashGuard:
    """连续崩溃 5 次进入熔断；不影响同 Cell 其他驱动。"""

    threshold: int = 5
    consecutive_failures: int = 0
    open: bool = False
    history: list[str] = field(default_factory=list)

    def record_failure(self, reason: str) -> bool:
        self.consecutive_failures += 1
        self.history.append(reason)
        if self.consecutive_failures >= self.threshold:
            self.open = True
        return self.open

    def record_success(self) -> None:
        self.consecutive_failures = 0
        self.open = False

    def assert_closed(self) -> None:
        if self.open:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动连续崩溃进入熔断",
                details={"consecutiveFailures": self.consecutive_failures},
            )


def _parse_cpu(value: str) -> float:
    match = _CPU_RE.match(value)
    if not match:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法 CPU 配额", details={"cpu": value})
    return float(match.group(1))


def _parse_memory(value: str) -> int:
    match = _MEMORY_RE.match(value)
    if not match:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法内存配额", details={"memory": value})
    amount = int(match.group(1))
    return amount * 1024 if match.group(2) == "Gi" else amount


def validate_sandbox_policy(
    manifest: DriverManifest, policy: ResourcePolicy | None = None
) -> None:
    policy = policy or ResourcePolicy()
    cpu = _parse_cpu(manifest.resources.cpu)
    if cpu > policy.max_cpu:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "CPU 配额超限",
            details={"cpu": manifest.resources.cpu, "max": policy.max_cpu},
        )
    memory = _parse_memory(manifest.resources.memory)
    if memory > policy.max_memory_mib:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "内存配额超限",
            details={"memory": manifest.resources.memory, "maxMiB": policy.max_memory_mib},
        )
    for entry in manifest.network.allow:
        host = entry.rsplit(":", 1)[0] if ":" in entry else entry
        if host in ("0.0.0.0/0", "::/0"):
            raise AppError(ErrorCode.DRV_UNSUPPORTED, "禁止全网白名单", details={"entry": entry})
    # 设备访问默认拒绝，按 manifest 显式授权；此处仅记录授权面，运行时由沙箱执行。
