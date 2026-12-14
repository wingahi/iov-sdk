"""内置协议网关注册表。"""

from __future__ import annotations

from iov_sdk.modules.gateway.base import Protocol, ProtocolGateway
from iov_sdk.modules.gateway.protocols.http import HttpGateway
from iov_sdk.modules.gateway.protocols.modbus import ModbusGateway
from iov_sdk.modules.gateway.protocols.mqtt import MqttGateway
from iov_sdk.modules.gateway.protocols.opcua import OpcUaGateway
from iov_sdk.modules.gateway.protocols.sip import SipGateway
from iov_sdk.modules.gateway.protocols.tcp import TcpGateway

GATEWAY_CLASSES: dict[Protocol, type[ProtocolGateway]] = {
    Protocol.MQTT: MqttGateway,
    Protocol.HTTP: HttpGateway,
    Protocol.TCP: TcpGateway,
    Protocol.SIP: SipGateway,
    Protocol.MODBUS: ModbusGateway,
    Protocol.OPC_UA: OpcUaGateway,
}

__all__ = [
    "GATEWAY_CLASSES",
    "HttpGateway",
    "ModbusGateway",
    "MqttGateway",
    "OpcUaGateway",
    "SipGateway",
    "TcpGateway",
]
