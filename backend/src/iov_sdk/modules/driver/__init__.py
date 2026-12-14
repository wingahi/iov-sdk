"""driver-framework：驱动 SPI（Python）与 manifest 校验（《05》§1.2/§4.1/§4.2）。

平台核心只用 Python；厂商 SDK 运行在 OCI 沙箱镜像内，通过版本化 IPC 交互。
"""

from iov_sdk.modules.driver.manifest import (
    load_manifest,
    verify_manifest_signature,
    verify_platform_compatibility,
)
from iov_sdk.modules.driver.runtime import DriverRuntimeService
from iov_sdk.modules.driver.service import DriverService
from iov_sdk.modules.driver.spi import (
    CommandResult,
    DeviceDriver,
    DriverContext,
    DriverInfo,
    spi_contract_check,
)

__all__ = [
    "CommandResult",
    "DeviceDriver",
    "DriverContext",
    "DriverInfo",
    "DriverRuntimeService",
    "DriverService",
    "load_manifest",
    "spi_contract_check",
    "verify_manifest_signature",
    "verify_platform_compatibility",
]
