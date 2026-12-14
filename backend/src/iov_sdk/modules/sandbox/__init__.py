"""sdk-sandbox：OCI 拉取、资源/网络/设备访问策略、IPC、容器监督与崩溃熔断（《05》§1.3）。"""

from iov_sdk.modules.sandbox.backend import (
    ContainerBackend,
    DockerBackend,
    ProcessBackend,
    SandboxLimits,
    SandboxSpec,
    build_backend,
)
from iov_sdk.modules.sandbox.ipc import (
    DriverHello,
    DriverIpcClient,
    DriverIpcServer,
    IpcProtocolError,
    negotiate_ipc_version,
)
from iov_sdk.modules.sandbox.oci import (
    OciManifest,
    OciReference,
    OciRegistryClient,
    parse_oci_reference,
    sha256_digest,
    verify_digest,
)
from iov_sdk.modules.sandbox.policy import (
    CrashGuard,
    EgressRule,
    NetworkPolicy,
    ResourcePolicy,
    firewall_commands,
    parse_egress_rules,
    validate_sandbox_policy,
)
from iov_sdk.modules.sandbox.supervisor import (
    CircuitState,
    DriverCircuit,
    DriverInstanceState,
    SandboxSupervisor,
    SupervisorConfig,
)

__all__ = [
    "CircuitState",
    "ContainerBackend",
    "CrashGuard",
    "DockerBackend",
    "DriverCircuit",
    "DriverHello",
    "DriverInstanceState",
    "DriverIpcClient",
    "DriverIpcServer",
    "EgressRule",
    "IpcProtocolError",
    "NetworkPolicy",
    "OciManifest",
    "OciReference",
    "OciRegistryClient",
    "ProcessBackend",
    "ResourcePolicy",
    "SandboxLimits",
    "SandboxSpec",
    "SandboxSupervisor",
    "SupervisorConfig",
    "build_backend",
    "firewall_commands",
    "negotiate_ipc_version",
    "parse_egress_rules",
    "parse_oci_reference",
    "sha256_digest",
    "validate_sandbox_policy",
    "verify_digest",
]
