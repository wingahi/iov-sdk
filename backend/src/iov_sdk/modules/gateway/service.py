"""协议网关服务：配置校验、生命周期、上行归一写入与下行指令编码。

上行统一写入 Kafka ``iov.raw``（字段与 stream-normalizer 对齐），由归一化链路
完成标准模型映射；下行仅做协议编码与传输，不替代 command-service 的编排语义。
"""

from __future__ import annotations

import json
import logging
from typing import Any
from uuid import UUID

from iov_sdk.infra.redpanda import RAW_TOPIC, RedpandaProducer
from iov_sdk.infra.repo import AuditRepository, DeviceRegistryRepository, GatewayRepository
from iov_sdk.kernel import iso, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    ConnectionState,
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    frame_to_bytes,
    parse_protocol,
)
from iov_sdk.modules.gateway.mapper import PointMapper
from iov_sdk.modules.gateway.protocols import GATEWAY_CLASSES
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.gateway")

_NETWORK_PROTOCOLS = {Protocol.MQTT, Protocol.TCP, Protocol.SIP, Protocol.MODBUS, Protocol.OPC_UA}
_DEVICE_SCOPED_PROTOCOLS = {Protocol.MODBUS, Protocol.OPC_UA}


def validate_gateway_config(protocol: Protocol, config: Any) -> dict[str, Any]:
    if config is None:
        config = {}
    if not isinstance(config, dict):
        raise AppError(ErrorCode.GW_CONFIG_INVALID, "网关 config 必须是对象")
    if protocol in _DEVICE_SCOPED_PROTOCOLS:
        device_key = str(config.get("deviceKey") or config.get("device_key") or "").strip()
        if not device_key:
            raise AppError(
                ErrorCode.GW_CONFIG_INVALID,
                "轮询类网关配置缺少 deviceKey",
                details={"protocol": protocol.value},
            )
    # 模拟模式不建立真实连接，允许省略 host/port。
    if protocol in _NETWORK_PROTOCOLS and not bool(config.get("simulate")):
        host = str(config.get("host") or "").strip()
        if not host:
            raise AppError(
                ErrorCode.GW_CONFIG_INVALID,
                "网关配置缺少 host",
                details={"protocol": protocol.value},
            )
        try:
            port = int(config.get("port") or 0)
        except (TypeError, ValueError) as exc:
            raise AppError(
                ErrorCode.GW_CONFIG_INVALID,
                "网关配置 port 非法",
                details={"protocol": protocol.value, "port": config.get("port")},
            ) from exc
        if port < 1 or port > 65535:
            raise AppError(
                ErrorCode.GW_CONFIG_INVALID,
                "网关配置 port 必须在 1~65535",
                details={"protocol": protocol.value, "port": port},
            )
    for key in ("timeoutS", "timeout_s", "pollIntervalS", "poll_interval_s"):
        if key in config:
            try:
                value = float(config[key])
            except (TypeError, ValueError) as exc:
                raise AppError(
                    ErrorCode.GW_CONFIG_INVALID,
                    f"网关配置 {key} 非法",
                ) from exc
            if value <= 0:
                raise AppError(
                    ErrorCode.GW_CONFIG_INVALID,
                    f"网关配置 {key} 必须大于 0",
                    details={key: value},
                )
    if protocol == Protocol.TCP:
        framing = str(config.get("framing") or "length-prefixed")
        if framing not in ("length-prefixed", "newline"):
            raise AppError(
                ErrorCode.GW_CONFIG_INVALID,
                "TCP framing 不支持",
                details={"framing": framing, "supported": ["length-prefixed", "newline"]},
            )
    if protocol == Protocol.MQTT and config.get("topicPrefix") is not None:
        prefix = str(config.get("topicPrefix")).strip("/")
        if not prefix:
            raise AppError(ErrorCode.GW_CONFIG_INVALID, "MQTT topicPrefix 不能为空")
    return dict(config)


class GatewayService:
    def __init__(
        self,
        repo: GatewayRepository,
        registry_repo: DeviceRegistryRepository,
        audit: AuditRepository,
        producer: RedpandaProducer,
        settings: Settings,
    ) -> None:
        self._repo = repo
        self._registry = registry_repo
        self._audit = audit
        self._producer = producer
        self._settings = settings
        self._instances: dict[UUID, tuple[Any, ProtocolGateway]] = {}
        # 按 (gatewayId, deviceKey) 缓存点位映射；deviceKey 为空表示网关级默认映射。
        self._mappers: dict[tuple[UUID, str], tuple[Any, PointMapper]] = {}

    async def shutdown(self) -> None:
        """进程退出时收敛所有网关连接。"""
        for _, instance in list(self._instances.values()):
            try:
                await instance.stop()
            except Exception:  # noqa: BLE001 - 退出阶段不抛出
                logger.warning("网关停止失败 gateway=%s", instance.config.gateway_id)
        self._instances.clear()
        self._mappers.clear()

    async def resume(self) -> None:
        """按持久化状态恢复上次运行中的网关（仅 IOV_RUN_GATEWAYS=true）。"""
        if not self._settings.run_gateways:
            return
        rows = await self._repo.list_running_instances()
        for row in rows:
            try:
                await self.start(row["tenant_id"], row["gateway_id"], actor="system")
            except Exception as exc:  # noqa: BLE001 - 单个网关失败不影响启动
                logger.warning("网关恢复失败 gateway=%s: %s", row["gateway_id"], exc)

    # ---------------------------------------------------------------- instances
    async def create(
        self, tenant_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        protocol = parse_protocol(payload.get("protocol", ""))
        name = str(payload.get("name") or "").strip()
        if not name:
            raise AppError(ErrorCode.GW_CONFIG_INVALID, "网关名称不能为空")
        config = validate_gateway_config(protocol, payload.get("config"))
        row = await self._repo.create_instance(
            tenant_id,
            {
                "name": name,
                "protocol": protocol.value,
                "config": config,
                "description": payload.get("description") or "",
            },
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.create",
            target=f"gateway/{row['gateway_id']}",
            result="SUCCESS",
            security_critical=True,
            after={"protocol": protocol.value, "name": name},
        )
        return row

    async def get(self, tenant_id: UUID, gateway_id: UUID) -> dict[str, Any]:
        row = await self._repo.get_instance(tenant_id, gateway_id)
        if row is None:
            raise AppError(
                ErrorCode.GW_NOT_FOUND,
                "网关不存在",
                details={"gatewayId": str(gateway_id)},
            )
        return row

    async def list(
        self,
        tenant_id: UUID,
        cursor: str | None,
        limit: int | None,
        *,
        protocol: str | None = None,
        status: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        protocol_value = parse_protocol(protocol).value if protocol else None
        return await self._repo.list_instances(
            tenant_id, cursor, limit, protocol=protocol_value, status=status
        )

    async def update(
        self, tenant_id: UUID, gateway_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        current = await self.get(tenant_id, gateway_id)
        fields: dict[str, Any] = {}
        if payload.get("name") is not None:
            name = str(payload["name"]).strip()
            if not name:
                raise AppError(ErrorCode.GW_CONFIG_INVALID, "网关名称不能为空")
            fields["name"] = name
        if payload.get("config") is not None:
            fields["config"] = validate_gateway_config(
                parse_protocol(current["protocol"]), payload["config"]
            )
        if payload.get("description") is not None:
            fields["description"] = payload["description"]
        updated = await self._repo.update_instance(tenant_id, gateway_id, fields)
        assert updated is not None
        if fields.get("config") is not None:
            # 连接参数变更必须重连：停止旧实例并将状态收敛为 STOPPED。
            cached = self._instances.pop(gateway_id, None)
            self._drop_mappers(gateway_id)
            if cached is not None:
                await cached[1].stop()
            if current["status"] in ("RUNNING", "STARTING", "DEGRADED", "FAILED"):
                updated = await self._repo.set_status(tenant_id, gateway_id, "STOPPED") or updated
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.update",
            target=f"gateway/{gateway_id}",
            result="SUCCESS",
            security_critical=False,
            before={"name": current["name"], "status": current["status"]},
            after={"name": updated["name"]},
        )
        return updated

    async def delete(self, tenant_id: UUID, gateway_id: UUID, *, actor: str) -> None:
        row = await self.get(tenant_id, gateway_id)
        if row["status"] in ("RUNNING", "STARTING"):
            raise AppError(
                ErrorCode.GW_INVALID_STATE,
                "网关运行中，请先停止",
                details={"gatewayId": str(gateway_id), "status": row["status"]},
            )
        instance = self._instances.pop(gateway_id, (None, None))[1]
        self._drop_mappers(gateway_id)
        if instance is not None:
            await instance.stop()
        await self._repo.delete_instance(tenant_id, gateway_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.delete",
            target=f"gateway/{gateway_id}",
            result="SUCCESS",
            security_critical=True,
            before={"name": row["name"], "protocol": row["protocol"]},
        )

    # --------------------------------------------------------------- lifecycle
    async def start(
        self, tenant_id: UUID, gateway_id: UUID, *, actor: str
    ) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        config = row.get("config") or {}
        protocol = parse_protocol(row["protocol"])
        if not self._settings.run_gateways and not bool(config.get("simulate")):
            raise AppError(
                ErrorCode.GW_NOT_RUNNING,
                "协议网关运行时未启用（IOV_RUN_GATEWAYS=false）",
                details={"gatewayId": str(gateway_id)},
            )
        instance = await self._instance_for(row)
        current_health = await instance.health()
        if current_health.state in (ConnectionState.CONNECTED, ConnectionState.CONNECTING):
            raise AppError(
                ErrorCode.GW_ALREADY_RUNNING,
                "网关已启动",
                details={"gatewayId": str(gateway_id)},
            )
        await self._repo.set_status(tenant_id, gateway_id, "STARTING")
        try:
            await instance.start()
        except AppError as exc:
            await self._repo.set_status(tenant_id, gateway_id, "FAILED", last_error=exc.message)
            raise
        updated = await self._repo.set_status(tenant_id, gateway_id, "RUNNING", started=True)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.start",
            target=f"gateway/{gateway_id}",
            result="SUCCESS",
            security_critical=True,
            after={"protocol": protocol.value, "simulate": bool(config.get("simulate"))},
        )
        return updated or row

    async def stop(self, tenant_id: UUID, gateway_id: UUID, *, actor: str) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        instance = self._instances.get(gateway_id, (None, None))[1]
        if instance is not None:
            await instance.stop()
        updated = await self._repo.set_status(tenant_id, gateway_id, "STOPPED")
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.stop",
            target=f"gateway/{gateway_id}",
            result="SUCCESS",
            security_critical=True,
            before={"status": row["status"]},
            after={"status": "STOPPED"},
        )
        return updated or row

    async def health(self, tenant_id: UUID, gateway_id: UUID) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        cached = self._instances.get(gateway_id)
        connections = await self._repo.list_connections(tenant_id, gateway_id)
        if cached is not None:
            health = await cached[1].health()
            return {
                "gatewayId": row["gateway_id"],
                "protocol": row["protocol"],
                "status": health.state.value,
                "connections": health.connections,
                "lastError": health.last_error,
                "startedAt": iso(health.started_at) if health.started_at else None,
                "stats": health.stats,
            }
        return {
            "gatewayId": row["gateway_id"],
            "protocol": row["protocol"],
            "status": row["status"],
            "connections": len(connections),
            "lastError": row.get("last_error"),
            "startedAt": None,
            "stats": {},
        }

    async def connections(
        self, tenant_id: UUID, gateway_id: UUID, limit: int | None = None
    ) -> list[dict[str, Any]]:
        await self.get(tenant_id, gateway_id)
        return await self._repo.list_connections(tenant_id, gateway_id, limit)

    # --------------------------------------------------------------- point mapping
    async def create_point(
        self,
        tenant_id: UUID,
        gateway_id: UUID,
        payload: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        data = {
            "device_id": payload.get("device_id"),
            "device_key": payload.get("device_key") or "",
            "protocol": row["protocol"],
            "source": str(payload.get("source") or "").strip(),
            "target": str(payload.get("target") or "").strip(),
            "data_type": str(payload.get("data_type") or "float"),
            "scale": payload.get("scale", 1.0),
            "offset": payload.get("offset", 0.0),
            "unit": payload.get("unit"),
            "enum_map": payload.get("enum_map") or {},
            "writable": bool(payload.get("writable", False)),
            "metadata": payload.get("metadata") or {},
        }
        PointMapper.from_records([data])
        point = await self._repo.create_point(tenant_id, gateway_id, data)
        await self._refresh_points(row)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.point.create",
            target=f"gateway/{gateway_id}/point/{point['point_id']}",
            result="SUCCESS",
            security_critical=False,
            after={"source": point["source"], "target": point["target"]},
        )
        return point

    async def list_points(
        self, tenant_id: UUID, gateway_id: UUID, *, device_key: str | None = None
    ) -> list[dict[str, Any]]:
        await self.get(tenant_id, gateway_id)
        return await self._repo.list_points(tenant_id, gateway_id, device_key=device_key)

    async def update_point(
        self,
        tenant_id: UUID,
        gateway_id: UUID,
        point_id: UUID,
        payload: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        updated = await self._repo.update_point(tenant_id, gateway_id, point_id, payload)
        if updated is None:
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位映射不存在",
                details={"pointId": str(point_id)},
            )
        PointMapper.from_records([updated])
        await self._refresh_points(row)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.point.update",
            target=f"gateway/{gateway_id}/point/{point_id}",
            result="SUCCESS",
            security_critical=False,
        )
        return updated

    async def delete_point(
        self, tenant_id: UUID, gateway_id: UUID, point_id: UUID, *, actor: str
    ) -> None:
        row = await self.get(tenant_id, gateway_id)
        deleted = await self._repo.delete_point(tenant_id, gateway_id, point_id)
        if not deleted:
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位映射不存在",
                details={"pointId": str(point_id)},
            )
        await self._refresh_points(row)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="gateway.point.delete",
            target=f"gateway/{gateway_id}/point/{point_id}",
            result="SUCCESS",
            security_critical=False,
        )

    # -------------------------------------------------------------- uplink/downlink
    async def uplink(
        self, tenant_id: UUID, gateway_id: UUID, request: dict[str, Any]
    ) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        instance = await self._instance_for(row)
        frame = request.get("frame")
        if request.get("encoding"):
            frame = frame_to_bytes(frame, str(request["encoding"]))
        message = await instance.decode_uplink(frame)
        if request.get("device_key"):
            message.device_key = str(request["device_key"])
        if request.get("event_type"):
            message.event_type = str(request["event_type"])
        if request.get("event_key"):
            message.event_key = str(request["event_key"])
        if request.get("raw_code"):
            message.raw_code = str(request["raw_code"])
        if request.get("device_ts"):
            message.device_ts = request["device_ts"]
        envelope = await self._publish_uplink(row, message)
        return {
            "gatewayId": row["gateway_id"],
            "protocol": row["protocol"],
            "deviceId": envelope["deviceId"],
            "deviceKey": envelope["_deviceKey"],
            "decoded": envelope["payload"],
            "envelope": {key: value for key, value in envelope.items() if not key.startswith("_")},
        }

    async def downlink(
        self, tenant_id: UUID, gateway_id: UUID, request: dict[str, Any]
    ) -> dict[str, Any]:
        row = await self.get(tenant_id, gateway_id)
        instance = await self._instance_for(row)
        device_key = request.get("device_key") or self._config_device_key(row) or None
        mapper = await self._mapper_for(row, device_key)
        params = dict(request.get("params") or {})
        if len(mapper) > 0:
            mapped = mapper.encode(params, parse_protocol(row["protocol"]))
            if mapped:
                params = mapped
        command = DownlinkCommand(
            service=str(request.get("service") or ""),
            params=params,
            device_key=device_key,
            command_id=request.get("command_id"),
            timeout_ms=int(request.get("timeout_ms") or 5000),
        )
        result = await instance.send_downlink(command)
        return {
            "gatewayId": row["gateway_id"],
            "protocol": row["protocol"],
            "sent": bool(result.get("sent")),
            "encoded": result.get("encoded"),
            "commandId": command.command_id,
        }

    async def ingest_http(
        self,
        gateway_id: UUID,
        device: dict[str, Any],
        frame: Any,
    ) -> dict[str, Any]:
        tenant_id = UUID(str(device["tenant_id"]))
        row = await self.get(tenant_id, gateway_id)
        if row["protocol"] != Protocol.HTTP.value:
            raise AppError(
                ErrorCode.GW_PROTOCOL_UNSUPPORTED,
                "该网关不是 HTTP 协议",
                details={"gatewayId": str(gateway_id), "protocol": row["protocol"]},
            )
        if str(device.get("tenant_id")) != str(row["tenant_id"]):
            raise AppError(
                ErrorCode.TENANT_MISMATCH,
                "设备与网关租户不一致",
                details={"gatewayId": str(gateway_id)},
            )
        instance = await self._instance_for(row)
        message = await instance.decode_uplink(frame)
        message.device_key = str(device["device_key"])
        envelope = await self._publish_uplink(row, message)
        return {
            "gatewayId": row["gateway_id"],
            "protocol": row["protocol"],
            "deviceId": envelope["deviceId"],
            "deviceKey": envelope["_deviceKey"],
            "decoded": envelope["payload"],
            "envelope": {key: value for key, value in envelope.items() if not key.startswith("_")},
        }

    # ------------------------------------------------------------------ internal
    @staticmethod
    def _config_device_key(row: dict[str, Any]) -> str:
        config = row.get("config") or {}
        return str(config.get("deviceKey") or config.get("device_key") or "").strip()

    def _drop_mappers(self, gateway_id: UUID) -> None:
        for key in [key for key in self._mappers if key[0] == gateway_id]:
            self._mappers.pop(key, None)

    @staticmethod
    def _config_fingerprint(row: dict[str, Any]) -> str:
        config = row.get("config") or {}
        return json.dumps(config, sort_keys=True, ensure_ascii=False, default=str)

    async def _mapper_for(self, row: dict[str, Any], device_key: str | None) -> PointMapper:
        cache_key = (row["gateway_id"], str(device_key or ""))
        cached = self._mappers.get(cache_key)
        if cached is not None:
            return cached[1]
        points = await self._repo.list_points(
            row["tenant_id"], row["gateway_id"], device_key=str(device_key or "") or None
        )
        mapper = PointMapper.from_records(points)
        self._mappers[cache_key] = (None, mapper)
        return mapper

    async def _refresh_points(self, row: dict[str, Any]) -> None:
        """点位变更后就地刷新映射，无需断开已建立的连接。"""
        gateway_id = row["gateway_id"]
        self._drop_mappers(gateway_id)
        cached = self._instances.get(gateway_id)
        if cached is not None:
            cached[1].mapper = await self._mapper_for(
                row, self._config_device_key(row) or None
            )

    async def _instance_for(self, row: dict[str, Any]) -> ProtocolGateway:
        gateway_id = row["gateway_id"]
        fingerprint = self._config_fingerprint(row)
        cached = self._instances.get(gateway_id)
        if cached is not None and cached[0] == fingerprint:
            return cached[1]
        protocol = parse_protocol(row["protocol"])
        mapper = await self._mapper_for(row, self._config_device_key(row) or None)
        runtime_config = dict(row.get("config") or {})
        runtime_config.setdefault("timeoutS", self._settings.gateway_connect_timeout_s)
        runtime_config.setdefault("pollIntervalS", self._settings.gateway_poll_interval_s)
        runtime_config.setdefault("maxFrameBytes", self._settings.gateway_tcp_max_frame_bytes)
        runtime_config.setdefault("reconnectJitterS", self._settings.gateway_reconnect_jitter_s)
        config = GatewayConfig(
            gateway_id=gateway_id,
            tenant_id=row["tenant_id"],
            name=row["name"],
            protocol=protocol,
            config=runtime_config,
            description=row.get("description") or "",
        )

        async def on_uplink(message: UplinkMessage) -> None:
            await self._publish_uplink(row, message)

        gateway_cls = GATEWAY_CLASSES[protocol]
        instance = gateway_cls(config, mapper, on_uplink)
        self._instances[gateway_id] = (fingerprint, instance)
        return instance

    async def _publish_uplink(
        self, row: dict[str, Any], message: UplinkMessage
    ) -> dict[str, Any]:
        tenant_id = UUID(str(row["tenant_id"]))
        device_key = str(message.device_key).strip() if message.device_key is not None else ""
        if not device_key:
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "上行消息缺少 deviceKey",
                details={"gatewayId": str(row["gateway_id"]), "protocol": row["protocol"]},
            )
        device = await self._registry.get_device_by_key(tenant_id, device_key)
        if device is None:
            raise AppError(
                ErrorCode.GW_DECODE_FAILED,
                "上行设备不存在",
                details={"deviceKey": device_key, "gatewayId": str(row["gateway_id"])},
            )
        protocol = parse_protocol(row["protocol"])
        mapper = await self._mapper_for(row, device_key)
        decoded = mapper.decode(message.payload, protocol)
        payload = decoded or message.payload
        device_ts = message.device_ts or utcnow()
        envelope = {
            "tenantId": str(tenant_id),
            "deviceId": str(device["device_id"]),
            "payload": payload,
            "eventType": message.event_type,
            "eventKey": message.event_key,
            "level": message.level,
            "deviceTs": iso(device_ts),
            "rawCode": message.raw_code,
            "rawRef": message.raw_ref,
            "gatewayId": str(row["gateway_id"]),
            "protocol": protocol.value,
            "_deviceKey": device_key,
        }
        published = {key: value for key, value in envelope.items() if not key.startswith("_")}
        await self._producer.publish(RAW_TOPIC, published, key=str(device["device_id"]))
        try:
            await self._repo.upsert_connection(
                tenant_id,
                row["gateway_id"],
                device_key=device_key,
                device_id=device["device_id"],
                state="CONNECTED",
                metrics={"lastEventType": message.event_type},
            )
        except Exception:  # noqa: BLE001 - 连接登记失败不阻断数据面
            logger.debug("网关连接登记失败 gateway=%s device=%s", row["gateway_id"], device_key)
        return envelope
