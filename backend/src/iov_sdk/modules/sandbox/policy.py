"""沙箱策略：进程/资源/网络/设备访问限制与连续崩溃熔断。

平台核心不链接厂商二进制；驱动以 OCI 容器运行，通过版本化 IPC 交互。
"""

from __future__ import annotations

import ipaddress
import re
from dataclasses import dataclass, field
from typing import Iterable

from iov_sdk.contracts.governance import DriverManifest
from iov_sdk.kernel.errors import AppError, ErrorCode

_MEMORY_RE = re.compile(r"^(\d+)(Mi|Gi)$")
_CPU_RE = re.compile(r"^(\d+(?:\.\d+)?)$")

IpNetwork = ipaddress.IPv4Network | ipaddress.IPv6Network


@dataclass(frozen=True)
class EgressRule:
    """一条 egress 白名单规则：具体 CIDR + 可选端口。"""

    network: IpNetwork
    port: int | None = None

    @property
    def is_ipv6(self) -> bool:
        return isinstance(self.network, ipaddress.IPv6Network)

    def render(self) -> str:
        suffix = f":{self.port}" if self.port is not None else ""
        return f"{self.network}{suffix}"


@dataclass(frozen=True)
class NetworkPolicy:
    """网络白名单边界：拒绝全网与过宽网段，限制规则数量避免规则爆炸。"""

    min_ipv4_prefix: int = 16
    min_ipv6_prefix: int = 48
    max_rules: int = 64


def _parse_allow_entry(entry: str) -> EgressRule:
    text = entry.strip()
    if not text:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "网络白名单条目不能为空", details={"entry": entry})
    # 先尝试整条作为 CIDR（兼容无端口的 IPv6），失败再按最后一段冒号拆端口。
    try:
        return EgressRule(ipaddress.ip_network(text, strict=False))
    except ValueError:
        pass
    host, sep, port_text = text.rpartition(":")
    if not sep or not port_text:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "网络白名单必须为 CIDR[:端口]",
            details={"entry": entry},
        )
    try:
        network = ipaddress.ip_network(host, strict=False)
    except ValueError as exc:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED, "非法 CIDR", details={"entry": entry}
        ) from exc
    try:
        port = int(port_text)
    except ValueError as exc:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED, "非法端口", details={"entry": entry}
        ) from exc
    if port < 1 or port > 65535:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法端口", details={"entry": entry, "port": port})
    return EgressRule(network, port)


def parse_egress_rules(
    entries: Iterable[str], policy: NetworkPolicy | None = None
) -> tuple[EgressRule, ...]:
    """解析并校验 ``network.allow``，返回可直接生成防火墙规则的白名单。"""
    policy = policy or NetworkPolicy()
    rules: list[EgressRule] = []
    for entry in entries:
        rule = _parse_allow_entry(entry)
        network = rule.network
        if network.prefixlen == 0 or network.network_address.is_unspecified:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "禁止全网白名单",
                details={"entry": entry},
            )
        if isinstance(network, ipaddress.IPv4Network):
            if network.prefixlen < policy.min_ipv4_prefix:
                raise AppError(
                    ErrorCode.DRV_UNSUPPORTED,
                    "禁止过宽网络白名单",
                    details={"entry": entry, "minPrefix": policy.min_ipv4_prefix},
                )
        elif network.prefixlen < policy.min_ipv6_prefix:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "禁止过宽网络白名单",
                details={"entry": entry, "minPrefix": policy.min_ipv6_prefix},
            )
        rules.append(rule)
    if len(rules) > policy.max_rules:
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "网络白名单条目过多",
            details={"count": len(rules), "max": policy.max_rules},
        )
    return tuple(rules)


def firewall_commands(
    source_ip: str, rules: Iterable[EgressRule], *, comment: str
) -> list[list[str]]:
    """按 CIDR+端口生成主机防火墙规则（默认拒绝，逐条放行）。

    规则插入 ``DOCKER-USER`` 链：先插入默认 DROP，再逐条插到链首，保证
    放行规则位于默认拒绝之前。IPv4/IPv6 分别使用 iptables/ip6tables。
    """
    commands: list[list[str]] = []
    source_is_ipv6 = ":" in source_ip
    family = "ip6tables" if source_is_ipv6 else "iptables"
    commands.append(
        [
            family,
            "-I",
            "DOCKER-USER",
            "1",
            "-s",
            source_ip,
            "-m",
            "comment",
            "--comment",
            comment,
            "-j",
            "DROP",
        ]
    )
    for rule in rules:
        if rule.is_ipv6 != source_is_ipv6:
            continue
        base = [family, "-I", "DOCKER-USER", "1", "-s", source_ip, "-d", str(rule.network)]
        if rule.port is None:
            commands.append(
                [*base, "-m", "comment", "--comment", comment, "-j", "RETURN"]
            )
            continue
        for protocol in ("tcp", "udp"):
            commands.append(
                [
                    *base,
                    "-p",
                    protocol,
                    "--dport",
                    str(rule.port),
                    "-m",
                    "comment",
                    "--comment",
                    comment,
                    "-j",
                    "RETURN",
                ]
            )
    return commands


def firewall_delete_commands(commands: Iterable[list[str]]) -> list[list[str]]:
    """把插入命令转换为删除命令，用于容器清理。"""
    deletes: list[list[str]] = []
    for command in commands:
        if len(command) < 3 or command[1] != "-I":
            continue
        deletes.append([command[0], "-D", *command[3:]])
    return deletes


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


def parse_cpu_quota(value: str) -> float:
    match = _CPU_RE.match(value)
    if not match:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法 CPU 配额", details={"cpu": value})
    return float(match.group(1))


def parse_memory_mib(value: str) -> int:
    match = _MEMORY_RE.match(value)
    if not match:
        raise AppError(ErrorCode.DRV_UNSUPPORTED, "非法内存配额", details={"memory": value})
    amount = int(match.group(1))
    return amount * 1024 if match.group(2) == "Gi" else amount


_parse_cpu = parse_cpu_quota
_parse_memory = parse_memory_mib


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
    # 复用同一套 CIDR+端口解析：拦截 0.0.0.0/0、::/0 与 /8 等过宽网段。
    parse_egress_rules(manifest.network.allow)
    # 设备访问默认拒绝，按 manifest 显式授权；此处仅记录授权面，运行时由沙箱执行。
