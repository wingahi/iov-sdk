"""驱动 SPI：与《05-详细设计》§4.1 的 Python 接口逐项对齐。"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DriverContext:
    driver_id: str
    tenant_id: str
    config: dict[str, Any] = field(default_factory=dict)
    credential: str = ""
    logger: Any = None


@dataclass
class CommandResult:
    ok: bool
    code: str
    data: dict[str, Any] | None = None


@dataclass
class DriverInfo:
    driver_id: str
    protocol: str
    version: str
    capabilities: list[str] = field(default_factory=list)


class DeviceDriver(ABC):
    """驱动合约：每驱动版本一个实例/容器，内部维护多设备会话（禁止每设备一进程）。"""

    @abstractmethod
    async def info(self) -> dict:
        """驱动元信息、协议、版本、能力集。"""

    @abstractmethod
    async def init(self, ctx: DriverContext) -> None: ...

    @abstractmethod
    async def connect(self, device_id: str) -> None: ...

    @abstractmethod
    async def disconnect(self, device_id: str) -> None: ...

    @abstractmethod
    async def collect(self, device_id: str, keys: list[str]) -> list[dict]:
        """按 key 采集；keys 为空表示全量。"""

    @abstractmethod
    async def write(self, device_id: str, service: str, params: dict) -> CommandResult: ...

    @abstractmethod
    async def subscribe(self, device_id: str, handler: Callable[[dict], Awaitable[None]]) -> None: ...

    @abstractmethod
    async def health(self, device_id: str) -> dict: ...

    @abstractmethod
    async def dispose(self) -> None: ...

    async def on_config(self, config: dict) -> None:
        """可选：配置热更新；校验失败应拒绝并保留旧配置。"""
        return None


_REQUIRED_METHODS = (
    "info",
    "init",
    "connect",
    "disconnect",
    "collect",
    "write",
    "subscribe",
    "health",
    "dispose",
)


def spi_contract_check(driver_cls: type) -> list[str]:
    """SPI 合约自检：返回缺失方法名列表（testkit 使用）。"""
    missing: list[str] = []
    for name in _REQUIRED_METHODS:
        method = getattr(driver_cls, name, None)
        if method is None or not callable(method):
            missing.append(name)
    return missing
