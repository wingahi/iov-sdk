"""可靠性机制：降级、熔断、路由、接管、区域自治与连接寻址（《05》第 5 章）。"""

from iov_sdk.reliability.addressing import AddressDecision, ConnectionAddressing
from iov_sdk.reliability.circuit import CircuitBreaker, DepState
from iov_sdk.reliability.degrade import DegradationManager, DegradeLevel, DegradeState
from iov_sdk.reliability.failover import CellState, FailoverOrchestrator
from iov_sdk.reliability.region import RegionAutonomy, RegionState
from iov_sdk.reliability.routing import NoAvailableCell, RoutingService, RoutingTable

__all__ = [
    "AddressDecision",
    "CellState",
    "CircuitBreaker",
    "ConnectionAddressing",
    "DegradationManager",
    "DegradeLevel",
    "DegradeState",
    "DepState",
    "FailoverOrchestrator",
    "NoAvailableCell",
    "RegionAutonomy",
    "RegionState",
    "RoutingService",
    "RoutingTable",
]
