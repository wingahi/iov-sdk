"""北向 MQTT 投递：按订阅目标 Broker 复用连接并发布标准事件。

平台不内置 Broker，只作为客户端连接业务侧 Broker；连接参数优先取订阅
``target.broker``，缺省时回落到 ``IOV_NORTHBOUND_MQTT_*`` 配置。QoS 与
topic 由订阅目标决定；paho 自带的重连策略负责断线重连。
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
import os
import threading
from dataclasses import dataclass
from typing import Any

import paho.mqtt.client as mqtt

from iov_sdk.settings import Settings

logger = logging.getLogger("iov.northbound.mqtt")


@dataclass(frozen=True)
class MqttBrokerConfig:
    host: str
    port: int
    client_id: str
    username: str
    password: str
    keepalive_s: int
    connect_timeout_s: float
    publish_timeout_s: float
    reconnect_min_delay_s: int
    reconnect_max_delay_s: int
    tls_ca_file: str = ""
    tls_cert_file: str = ""
    tls_key_file: str = ""
    tls_insecure: bool = False

    def identity(self) -> str:
        """连接复用键；密码只参与哈希，不进入键明文。"""
        password_hash = hashlib.sha256(self.password.encode("utf-8")).hexdigest()[:16]
        return "|".join(
            [
                self.host,
                str(self.port),
                self.client_id,
                self.username,
                password_hash,
                self.tls_ca_file,
                self.tls_cert_file,
                self.tls_key_file,
                "1" if self.tls_insecure else "0",
            ]
        )


def broker_from_target(target: dict[str, Any], settings: Settings) -> MqttBrokerConfig:
    """把订阅 target 解析成 Broker 连接参数；target 未给出的项使用平台默认配置。"""
    broker = target.get("broker") or {}
    host = str(broker.get("host") or settings.northbound_mqtt_host or "").strip()
    if not host:
        raise ValueError("MQTT 目标未配置 broker.host，且平台未设置 IOV_NORTHBOUND_MQTT_HOST")
    port = int(broker.get("port") or settings.northbound_mqtt_port)

    username = broker.get("username")
    if username is None:
        username = settings.northbound_mqtt_username
    username = str(username or "")

    password = broker.get("password")
    password_env = broker.get("passwordEnv") or broker.get("password_env")
    if password is None and password_env:
        password = os.environ.get(str(password_env))
        if password is None:
            raise ValueError(f"MQTT 凭据引用不存在: {password_env}")
    if password is None:
        password = settings.northbound_mqtt_password
    password = str(password or "")

    client_id = str(broker.get("clientId") or broker.get("client_id") or "").strip()
    if not client_id:
        digest = hashlib.sha256(f"{host}:{port}:{username}".encode("utf-8")).hexdigest()[:10]
        cell = settings.cell_id or "cell"
        client_id = f"{settings.northbound_mqtt_client_id}-{cell}-{digest}"

    tls = broker.get("tls") or {}
    ca_file = str(tls.get("caCertFile") or tls.get("ca_cert_file") or settings.northbound_mqtt_tls_ca_file)
    cert_file = str(
        tls.get("clientCertFile") or tls.get("client_cert_file") or settings.northbound_mqtt_tls_cert_file
    )
    key_file = str(
        tls.get("clientKeyFile") or tls.get("client_key_file") or settings.northbound_mqtt_tls_key_file
    )
    if bool(cert_file) != bool(key_file):
        raise ValueError("MQTT TLS 客户端证书与私钥必须同时配置")
    insecure = bool(tls.get("insecureSkipVerify", tls.get("insecure_skip_verify", settings.northbound_mqtt_tls_insecure)))

    return MqttBrokerConfig(
        host=host,
        port=port,
        client_id=client_id,
        username=username,
        password=password,
        keepalive_s=settings.northbound_mqtt_keepalive_s,
        connect_timeout_s=settings.northbound_mqtt_connect_timeout_s,
        publish_timeout_s=settings.northbound_mqtt_publish_timeout_s,
        reconnect_min_delay_s=settings.northbound_mqtt_reconnect_min_delay_s,
        reconnect_max_delay_s=settings.northbound_mqtt_reconnect_max_delay_s,
        tls_ca_file=ca_file,
        tls_cert_file=cert_file,
        tls_key_file=key_file,
        tls_insecure=insecure,
    )


class _BrokerConnection:
    """单个 Broker 的 paho 客户端；由 paho 网络线程负责重连。"""

    def __init__(self, config: MqttBrokerConfig) -> None:
        self._config = config
        self._connected = threading.Event()
        self._last_error = ""
        client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=config.client_id,
            protocol=mqtt.MQTTv311,
        )
        if config.username:
            client.username_pw_set(config.username, config.password or None)
        if config.tls_ca_file or config.tls_cert_file or config.tls_insecure:
            client.tls_set(
                ca_certs=config.tls_ca_file or None,
                certfile=config.tls_cert_file or None,
                keyfile=config.tls_key_file or None,
            )
            client.tls_insecure_set(config.tls_insecure)
        client.reconnect_delay_set(
            min_delay=max(1, config.reconnect_min_delay_s),
            max_delay=max(1, config.reconnect_max_delay_s),
        )
        client.on_connect = self._on_connect
        client.on_disconnect = self._on_disconnect
        self._client = client
        self._started = False

    def _on_connect(
        self, client: Any, userdata: Any, flags: Any, reason_code: Any, properties: Any = None
    ) -> None:
        if getattr(reason_code, "is_failure", True):
            self._last_error = f"MQTT connect refused: {reason_code}"
            self._connected.clear()
            return
        self._connected.set()
        logger.info(
            "北向 MQTT 已连接 host=%s port=%s client_id=%s",
            self._config.host,
            self._config.port,
            self._config.client_id,
        )

    def _on_disconnect(self, *args: Any) -> None:
        self._connected.clear()

    def start(self) -> None:
        if self._started:
            return
        self._client.connect_async(
            self._config.host, self._config.port, keepalive=self._config.keepalive_s
        )
        self._client.loop_start()
        self._started = True

    def publish(self, topic: str, body: bytes, qos: int) -> None:
        self.start()
        if not self._connected.wait(self._config.connect_timeout_s):
            raise ConnectionError(
                f"MQTT Broker 未连接: {self._config.host}:{self._config.port} {self._last_error}".strip()
            )
        info = self._client.publish(topic, body, qos=qos)
        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise ConnectionError(f"MQTT publish 失败 rc={info.rc}")
        if qos > 0:
            info.wait_for_publish(timeout=self._config.publish_timeout_s)
            if not info.is_published():
                raise TimeoutError(f"MQTT QoS{qos} 投递未确认 topic={topic}")

    def close(self) -> None:
        client = self._client
        try:
            if self._started:
                client.disconnect()
        except (ValueError, OSError):
            pass
        finally:
            if self._started:
                client.loop_stop()
            self._started = False
            self._connected.clear()


class NorthboundMqttPublisher:
    """按 Broker 连接参数复用 paho 客户端，供 EventService 投递 MQTT 目标。"""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._connections: dict[str, _BrokerConnection] = {}
        self._locks: dict[str, asyncio.Lock] = {}
        self._closed = False

    @property
    def active_connections(self) -> int:
        return len(self._connections)

    async def publish(self, target: dict[str, Any], payload: dict[str, Any]) -> None:
        if self._closed:
            raise RuntimeError("北向 MQTT 投递器已关闭")
        config = broker_from_target(target, self._settings)
        topic = str(target.get("topic") or "").strip()
        if not topic:
            raise ValueError("MQTT 目标缺少 topic")
        qos = target.get("qos")
        qos = int(qos) if qos is not None else self._settings.northbound_mqtt_qos
        if qos not in (0, 1, 2):
            raise ValueError(f"MQTT QoS 非法: {qos}")
        identity = config.identity()
        async with self._lock_for(identity):
            connection = self._connections.get(identity)
            if connection is None:
                connection = _BrokerConnection(config)
                self._connections[identity] = connection
            body = json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8")
            await asyncio.to_thread(connection.publish, topic, body, qos)

    def _lock_for(self, identity: str) -> asyncio.Lock:
        lock = self._locks.get(identity)
        if lock is None:
            lock = asyncio.Lock()
            self._locks[identity] = lock
        return lock

    async def close(self) -> None:
        self._closed = True
        connections = list(self._connections.values())
        self._connections.clear()
        for connection in connections:
            await asyncio.to_thread(connection.close)


__all__ = ["MqttBrokerConfig", "NorthboundMqttPublisher", "broker_from_target"]
