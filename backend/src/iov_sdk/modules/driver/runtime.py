"""驱动运行时：OCI 拉取、沙箱启动、IPC 注入、崩溃熔断与健康采集（《05》§1.2/§1.3）。

每个驱动版本在 Cell 内一个沙箱实例，内部维护多设备会话；平台核心只通过
版本化 IPC 调用驱动，不链接厂商二进制。

运行时语义闭环：
- 熔断只投影设备状态，``device.status`` 由 lifecycle-service 唯一写入；
  熔断恢复（熔断器回到 CLOSED）后按 ``last_error`` 标记回切 ``DEGRADED→ACTIVE``。
- 驱动主动推送的 ``event`` 帧按 ``deviceId`` 分发到事件/告警通道并按订阅上报；
  IPC 订阅以 JSON 参数表达，Python callable 不跨进程传递。
- ``container_id`` 持久化；后端进程重启后启动对账并按策略重新拉起实例。
- 按 ``collection_interval`` 周期调用 ``collect``；配置变更通过 ``on_config`` 推送到驱动。
"""

from __future__ import annotations

import asyncio
import json
import logging
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from iov_sdk.contracts.common import AlertLevel, EventType
from iov_sdk.contracts.governance import DriverManifest
from iov_sdk.infra.repo import AuditRepository, DeviceRegistryRepository, DriverRepository
from iov_sdk.kernel import utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.driver.manifest import (
    load_manifest,
    verify_manifest_signature,
    verify_platform_compatibility,
)
from iov_sdk.modules.lifecycle import LifecycleService
from iov_sdk.modules.observability.metrics import METRICS
from iov_sdk.modules.observability.notify import AlertNotifier, NotificationChannel
from iov_sdk.modules.sandbox.backend import ContainerBackend, SandboxLimits, SandboxSpec, build_backend
from iov_sdk.modules.sandbox.oci import OciReference, OciRegistryClient, parse_oci_reference
from iov_sdk.modules.sandbox.policy import (
    ResourcePolicy,
    parse_cpu_quota,
    parse_memory_mib,
    validate_sandbox_policy,
)
from iov_sdk.modules.sandbox.supervisor import (
    CircuitState,
    DriverCircuit,
    DriverInstanceState,
    SandboxSupervisor,
    SupervisorConfig,
)
from iov_sdk.modules.stream.channels import NorthboundChannelHub
from iov_sdk.modules.stream.event_service import EventService, dedupe_key
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.driver.runtime")

_INVOKABLE_METHODS = frozenset(
    {
        "info",
        "init",
        "connect",
        "disconnect",
        "collect",
        "write",
        "subscribe",
        "health",
        "dispose",
        "on_config",
    }
)

# lifecycle-service 写入的熔断原因前缀：恢复时据此只回切由熔断导致的 DEGRADED。
_CIRCUIT_REASON_PREFIX = "驱动熔断"
_CIRCUIT_ALARM_CODE = "driver.circuit_open"
_TERMINAL_STATES = frozenset({DriverInstanceState.STOPPED.value, DriverInstanceState.FAILED.value})
_ACTIVE_DEVICE_STATES = ("ACTIVE",)
_DEGRADED_DEVICE_STATES = ("DEGRADED",)
_COLLECTABLE_DEVICE_STATES = ("ACTIVE", "DEGRADED")
_EVENT_TYPES = frozenset(item.value for item in EventType)
_ALERT_LEVELS = frozenset(item.value for item in AlertLevel)


class DriverRuntimeService:
    def __init__(
        self,
        repo: DriverRepository,
        audit: AuditRepository,
        settings: Settings,
        notifier: AlertNotifier | None = None,
        *,
        lifecycle: LifecycleService | None = None,
        registry: DeviceRegistryRepository | None = None,
        events: EventService | None = None,
        channels: NorthboundChannelHub | None = None,
    ) -> None:
        self._repo = repo
        self._audit = audit
        self._settings = settings
        self._notifier = notifier
        self._lifecycle = lifecycle
        self._registry = registry
        self._events = events
        self._channels = channels
        self._backend: ContainerBackend = build_backend(
            kind=settings.driver_runtime_backend,
            docker_socket=settings.driver_runtime_docker_socket,
            process_root=settings.driver_runtime_process_root,
            registry_username=settings.driver_oci_registry_username,
            registry_password=settings.driver_oci_registry_password,
            timeout_s=settings.driver_oci_timeout_s,
        )
        self._oci = OciRegistryClient(
            insecure_registries=settings.driver_oci_insecure_registries.split(","),
            username=settings.driver_oci_registry_username,
            password=settings.driver_oci_registry_password,
            timeout_s=settings.driver_oci_timeout_s,
        )
        self._supervisors: dict[UUID, SandboxSupervisor] = {}
        self._init_params: dict[UUID, dict[str, Any]] = {}
        self._instance_cells: dict[UUID, str] = {}
        self._collection_intervals: dict[UUID, float] = {}
        self._collection_wakeups: dict[UUID, asyncio.Event] = {}
        self._collection_tasks: dict[UUID, asyncio.Task[Any]] = {}
        self._subscriptions: dict[UUID, dict[str, dict[str, Any]]] = {}
        self._restart_reported: dict[UUID, int] = {}
        self._closed = False
        self._lock = asyncio.Lock()

    # -------------------------------------------------------------- startup
    async def startup(self) -> None:
        """后端进程启动时对账：接管上一进程遗留的活跃实例（按策略重新拉起）。"""
        if not self._settings.driver_runtime_enabled:
            return
        try:
            rows = await self._repo.list_instances(limit=self._settings.driver_max_instances_per_cell)
        except Exception:  # noqa: BLE001 - 对账失败不阻断启动
            logger.exception("驱动实例启动对账查询失败")
            return
        for row in rows:
            if str(row.get("state")) in _TERMINAL_STATES:
                continue
            if self._settings.cell_id and str(row.get("cell_id")) != self._settings.cell_id:
                continue
            await self._reconcile_instance(row)

    async def _reconcile_instance(self, row: dict[str, Any]) -> None:
        instance_id = row["instance_id"]
        driver_id = row["driver_id"]
        version = row["version"]
        cell = str(row.get("cell_id") or self._settings.cell_id or "")
        if not (row.get("container_id") or row.get("init_config") or row.get("ipc_socket")):
            # 无运行时足迹（如 seed 演示数据）不属于本进程遗留实例，保持原状。
            logger.info("跳过无运行时足迹的驱动实例 instance=%s", instance_id)
            return
        logger.warning(
            "接管遗留驱动实例 instance=%s driver=%s state=%s container=%s",
            instance_id,
            driver_id,
            row.get("state"),
            row.get("container_id"),
        )
        version_row = await self._repo.get_version(driver_id, version)
        if version_row is None:
            await self._mark_instance_failed(instance_id, driver_id, "驱动版本缺失，无法接管")
            return
        init_config = row.get("init_config") or {}
        tenant_raw = init_config.get("tenantId")
        try:
            tenant_id = UUID(str(tenant_raw)) if tenant_raw else UUID(int=0)
        except (TypeError, ValueError):
            tenant_id = UUID(int=0)
        init_params = {
            "tenantId": str(tenant_id),
            "config": init_config.get("config") or {},
            # 短期凭据不落盘，重启后由驱动重新获取；因此这里显式置空。
            "credential": "",
        }
        socket_path = str(row.get("ipc_socket") or "")
        if not socket_path:
            socket_path = str(Path(self._settings.driver_runtime_ipc_dir) / f"{instance_id}.sock")
        # 先清理旧容器，再把 DB 中的 RUNNING/last_health 复位，避免残留假健康。
        await self._discard_container(row.get("container_id"))
        await self._repo.update_instance(
            instance_id,
            state=DriverInstanceState.STARTING.value,
            container_id=None,
            last_health=None,
            last_error="后端重启接管：重新拉起驱动实例",
        )
        try:
            await self._repo.record_health(
                instance_id,
                driver_id,
                DriverInstanceState.STARTING.value,
                {"state": DriverInstanceState.STARTING.value, "reason": "reconcile_after_restart"},
                restarts=int(row.get("restart_count", 0)),
            )
            manifest = self._validate_manifest(version_row["manifest"])
            spec = self._build_spec(instance_id, manifest, socket_path)
            reference = parse_oci_reference(manifest.runtime)
            digest = await self._ensure_image(reference)
            spec = replace(spec, image_digest=digest)
            await self._repo.update_instance(instance_id, image_digest=digest)
            supervisor = self._build_supervisor(instance_id, driver_id, spec, init_params=init_params)
            await supervisor.start_initial()
            await supervisor.invoke("info", {}, timeout_s=self._settings.driver_health_timeout_s)
            self._supervisors[instance_id] = supervisor
            self._init_params[instance_id] = init_params
            self._instance_cells[instance_id] = cell
            self._start_collection(instance_id, driver_id, init_params.get("config") or {})
            await self._audit.append(
                tenant_id,
                actor="system",
                action="driver.instance.reconcile",
                target=f"driver-instance/{instance_id}",
                result="SUCCESS",
                security_critical=True,
                before={"state": row.get("state"), "containerId": row.get("container_id")},
                after={"state": DriverInstanceState.RUNNING.value, "containerId": supervisor.container_id},
            )
        except Exception as exc:  # noqa: BLE001 - 接管失败登记 FAILED，等待人工重启
            logger.exception("接管驱动实例失败 instance=%s", instance_id)
            await self._mark_instance_failed(instance_id, driver_id, f"接管失败: {exc}")

    async def _discard_container(self, container_id: str | None) -> None:
        if not container_id:
            return
        try:
            await self._backend.stop(container_id)
            await self._backend.remove(container_id)
        except Exception:  # noqa: BLE001 - 旧容器可能已不存在
            logger.warning("遗留驱动容器清理失败 container=%s", container_id)

    async def _mark_instance_failed(
        self, instance_id: UUID, driver_id: UUID, reason: str
    ) -> None:
        try:
            await self._repo.update_instance(
                instance_id,
                state=DriverInstanceState.FAILED.value,
                stopped_at=datetime.now(UTC),
                last_error=reason,
            )
            await self._repo.record_health(
                instance_id,
                driver_id,
                DriverInstanceState.FAILED.value,
                {"state": DriverInstanceState.FAILED.value, "reason": reason},
            )
        except Exception:  # noqa: BLE001 - 失败登记不能掩盖原始异常
            logger.exception("驱动实例失败状态登记异常 instance=%s", instance_id)

    # ------------------------------------------------------------------ start
    async def start(
        self,
        tenant_id: UUID,
        driver_id: UUID,
        *,
        version: str | None,
        cell_id: str | None,
        config: dict[str, Any] | None,
        credential: str | None,
        actor: str,
    ) -> dict[str, Any]:
        if not self._settings.driver_runtime_enabled:
            raise AppError(ErrorCode.DRV_LOAD_FAILED, "驱动运行时未启用")
        driver = await self._repo.get(driver_id)
        if driver is None:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED, "驱动不存在", details={"driverId": str(driver_id)}
            )
        target_version = version or driver.get("current_version")
        if not target_version:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动没有可运行版本",
                details={"driverId": str(driver_id)},
            )
        version_row = await self._repo.get_version(driver_id, target_version)
        if version_row is None:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动版本不存在",
                details={"driverId": str(driver_id), "version": target_version},
            )
        cell = cell_id or self._settings.cell_id
        if not cell:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "缺少 Cell 上下文，无法启动驱动实例")

        manifest = self._validate_manifest(version_row["manifest"])
        existing = await self._repo.list_instances(
            driver_id=driver_id, cell_id=cell, limit=100
        )
        for row in existing:
            if row["version"] == target_version and row["state"] not in _TERMINAL_STATES:
                raise AppError(
                    ErrorCode.DRV_LOAD_FAILED,
                    "该 Cell 已存在同版本活跃驱动实例",
                    details={
                        "instanceId": str(row["instance_id"]),
                        "driverId": str(driver_id),
                        "version": target_version,
                        "cellId": cell,
                    },
                )
        if await self._repo.count_instances(cell) >= self._settings.driver_max_instances_per_cell:
            raise AppError(
                ErrorCode.SCALE_BACKPRESSURE,
                "Cell 驱动实例数达到上限",
                details={"cellId": cell, "max": self._settings.driver_max_instances_per_cell},
            )

        instance_id = uuid7()
        socket_path = str(Path(self._settings.driver_runtime_ipc_dir) / f"{instance_id}.sock")
        Path(socket_path).parent.mkdir(parents=True, exist_ok=True)
        Path(self._settings.driver_runtime_log_dir).mkdir(parents=True, exist_ok=True)
        Path(self._settings.driver_runtime_state_dir).mkdir(parents=True, exist_ok=True)

        runtime_config = config or {}
        init_config = {"tenantId": str(tenant_id), "config": runtime_config}
        instance = await self._repo.create_instance(
            driver_id,
            target_version,
            cell,
            DriverInstanceState.STARTING.value,
            instance_id=instance_id,
            ipc_socket=socket_path,
            init_config=init_config,
        )
        del instance
        init_params = {
            "tenantId": str(tenant_id),
            "config": runtime_config,
            "credential": credential or "",
        }
        spec = self._build_spec(instance_id, manifest, socket_path)

        supervisor: SandboxSupervisor | None = None
        try:
            digest = await self._ensure_image(parse_oci_reference(manifest.runtime))
            spec = replace(spec, image_digest=digest)
            await self._repo.update_instance(instance_id, image_digest=digest)
            supervisor = self._build_supervisor(
                instance_id, driver_id, spec, init_params=init_params
            )
            health = await supervisor.start_initial()
            await supervisor.invoke("info", {}, timeout_s=self._settings.driver_health_timeout_s)
            self._supervisors[instance_id] = supervisor
            self._init_params[instance_id] = init_params
            self._instance_cells[instance_id] = cell
            self._start_collection(instance_id, driver_id, runtime_config)
            await self._audit.append(
                tenant_id,
                actor=actor,
                action="driver.instance.start",
                target=f"driver/{manifest.driver_id}@{manifest.version}",
                result="SUCCESS",
                security_critical=True,
                after={
                    "instanceId": str(instance_id),
                    "cellId": cell,
                    "imageDigest": digest,
                    "health": health,
                },
            )
            return await self._instance_out(instance_id)
        except AppError:
            if supervisor is not None:
                await supervisor.stop()
            await self._fail_instance(instance_id, driver_id)
            raise
        except Exception as exc:  # noqa: BLE001 - 显式转换为稳定错误码
            if supervisor is not None:
                await supervisor.stop()
            await self._fail_instance(instance_id, driver_id)
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例启动失败",
                details={"instanceId": str(instance_id), "error": str(exc)},
            ) from exc

    def _validate_manifest(self, raw: dict[str, Any]) -> DriverManifest:
        manifest = load_manifest(raw)
        verify_manifest_signature(manifest, self._settings.driver_signing_key)
        verify_platform_compatibility(manifest, self._settings.platform_version)
        validate_sandbox_policy(manifest)
        return manifest

    async def _ensure_image(self, reference: OciReference) -> str:
        policy = self._settings.driver_runtime_pull_policy
        if policy == "never":
            digest = await self._backend.local_image_digest(reference, reference.digest)
            if digest is None:
                raise AppError(
                    ErrorCode.DRV_LOAD_FAILED,
                    "pull_policy=never 且本地镜像不存在",
                    details={"image": reference.pull_name},
                )
            return digest
        if policy == "if_not_present":
            local = await self._backend.local_image_digest(reference, reference.digest)
            if local is not None:
                return local
        digest = reference.digest
        if self._settings.driver_oci_verify:
            resolved = await self._oci.resolve(reference)
            digest = resolved.digest
        return await self._backend.pull(reference, digest)

    def _build_spec(
        self, instance_id: UUID, manifest: DriverManifest, socket_path: str
    ) -> SandboxSpec:
        reference = parse_oci_reference(manifest.runtime)
        return SandboxSpec(
            instance_id=str(instance_id),
            driver_id=manifest.driver_id,
            version=manifest.version,
            image=reference.pull_name,
            image_digest="",
            entrypoint=manifest.entrypoint,
            ipc_version=manifest.ipc_version,
            ipc_socket=socket_path,
            limits=SandboxLimits(
                cpu=parse_cpu_quota(manifest.resources.cpu),
                memory_mib=parse_memory_mib(manifest.resources.memory),
                max_open_files=ResourcePolicy().max_open_files,
                max_threads=ResourcePolicy().max_threads,
                tmpfs_mib=self._settings.driver_container_tmpfs_mib,
            ),
            network_allow=tuple(manifest.network.allow),
            serial_devices=tuple(manifest.device_access.serial),
            usb_devices=tuple(manifest.device_access.usb),
            readonly_rootfs=self._settings.driver_container_readonly_rootfs,
            network_name=self._settings.driver_egress_network,
            ipc_host_dir=self._settings.driver_runtime_ipc_host_dir,
            log_dir=self._settings.driver_runtime_log_dir,
        )

    def _build_supervisor(
        self,
        instance_id: UUID,
        driver_id: UUID,
        spec: SandboxSpec,
        *,
        init_params: dict[str, Any],
    ) -> SandboxSupervisor:
        async def on_state(state: DriverInstanceState, reason: str | None) -> None:
            await self._repo.update_instance(
                instance_id, state=state.value, last_error=reason
            )
            METRICS.set_driver_instance_state(spec.driver_id, state.value)
            circuit_code = {
                DriverInstanceState.OPEN: 2,
                DriverInstanceState.DEGRADED: 1,
                DriverInstanceState.RESTARTING: 1,
            }.get(state, 0)
            METRICS.set_driver_circuit(spec.driver_id, circuit_code)
            if state is DriverInstanceState.OPEN:
                await self._degrade_driver_devices(driver_id, reason)

        async def on_health(metrics: dict[str, Any]) -> None:
            state = str(metrics.get("state") or DriverInstanceState.RUNNING.value)
            supervisor = self._supervisors.get(instance_id)
            restarts = supervisor.restart_count if supervisor is not None else int(
                metrics.get("restarts", 0)
            )
            await self._repo.record_health(
                instance_id, driver_id, state, metrics, restarts=restarts
            )
            self._observe_restarts(instance_id, spec.driver_id, restarts)
            METRICS.observe_driver_health(
                spec.driver_id,
                state,
                float(metrics.get("cpuPercent", 0) or 0),
                float(metrics.get("memoryMb", 0) or 0),
            )
            circuit_state = str(metrics.get("circuitState", CircuitState.CLOSED.value))
            METRICS.set_driver_circuit(
                spec.driver_id, {"CLOSED": 0, "HALF_OPEN": 1, "OPEN": 2}.get(circuit_state, 0)
            )
            if circuit_state == CircuitState.CLOSED.value:
                await self._recover_driver_devices(driver_id)

        async def on_alert(event: str, payload: dict[str, Any]) -> None:
            logger.error("驱动熔断 event=%s payload=%s", event, payload)
            await self._notify_circuit_alert(payload)

        async def on_event(message: dict[str, Any]) -> None:
            await self._handle_driver_event(instance_id, message)

        async def on_container(container_id: str | None) -> None:
            await self._repo.update_instance(instance_id, container_id=container_id)

        return SandboxSupervisor(
            spec,
            self._backend,
            circuit=DriverCircuit(
                threshold=self._settings.driver_restart_threshold,
                open_seconds=self._settings.driver_circuit_open_s,
                recovery_seconds=self._settings.driver_circuit_recovery_s,
            ),
            config=SupervisorConfig(
                health_interval_s=self._settings.driver_health_interval_s,
                health_timeout_s=self._settings.driver_health_timeout_s,
                health_failure_threshold=self._settings.driver_health_failure_threshold,
                start_timeout_s=self._settings.driver_start_timeout_s,
                backoff_min_s=self._settings.driver_restart_backoff_min_s,
                backoff_max_s=self._settings.driver_restart_backoff_max_s,
                backoff_jitter_s=self._settings.driver_restart_jitter_s,
            ),
            on_state=on_state,
            on_health=on_health,
            on_alert=on_alert,
            on_event=on_event,
            on_container=on_container,
            init_params=init_params,
        )

    def _observe_restarts(self, instance_id: UUID, driver_key: str, restarts: int) -> None:
        previous = self._restart_reported.get(instance_id, 0)
        if restarts <= previous:
            return
        for _ in range(restarts - previous):
            METRICS.observe_driver_restart(driver_key)
        self._restart_reported[instance_id] = restarts

    async def _fail_instance(self, instance_id: UUID, driver_id: UUID) -> None:
        supervisor = self._supervisors.pop(instance_id, None)
        if supervisor is not None:
            await supervisor.stop()
        self._stop_collection(instance_id)
        try:
            await self._repo.update_instance(
                instance_id,
                state=DriverInstanceState.FAILED.value,
                stopped_at=datetime.now(UTC),
            )
            await self._repo.record_health(
                instance_id,
                driver_id,
                DriverInstanceState.FAILED.value,
                {"state": DriverInstanceState.FAILED.value, "reason": "start failed"},
            )
        except Exception:  # noqa: BLE001 - 失败登记不能掩盖原始异常
            logger.exception("驱动实例失败状态登记异常 instance=%s", instance_id)

    # --------------------------------------------------- device state projection
    async def _degrade_driver_devices(self, driver_id: UUID, reason: str | None) -> None:
        """熔断时经 lifecycle-service 把驱动下 ACTIVE 设备投影为 DEGRADED。"""
        if self._lifecycle is None:
            logger.error("lifecycle-service 未注入，无法投影驱动熔断设备状态 driver=%s", driver_id)
            return
        try:
            devices = await self._repo.list_driver_devices(
                driver_id, states=_ACTIVE_DEVICE_STATES
            )
        except Exception:  # noqa: BLE001 - 投影失败不阻断熔断
            logger.exception("查询驱动设备失败 driver=%s", driver_id)
            return
        circuit_reason = f"{_CIRCUIT_REASON_PREFIX}: {reason or 'consecutive failures'}"
        for device in devices:
            try:
                await self._lifecycle.degrade(
                    device["tenant_id"],
                    device["device_id"],
                    reason=circuit_reason,
                    actor="driver-runtime",
                )
            except AppError as exc:
                logger.warning(
                    "设备降级被拒绝 device=%s code=%s reason=%s",
                    device["device_id"],
                    exc.code,
                    exc.message,
                )
                continue
            await self._publish_device_event(
                device["tenant_id"],
                device["device_id"],
                event_type=EventType.ALARM.value,
                event_key=_CIRCUIT_ALARM_CODE,
                level=AlertLevel.MAJOR.value,
                payload={"reason": circuit_reason, "driverId": str(driver_id)},
            )

    async def _recover_driver_devices(self, driver_id: UUID) -> None:
        """熔断恢复后把由熔断导致的 DEGRADED 设备经 lifecycle 回切为 ACTIVE。"""
        if self._lifecycle is None:
            return
        try:
            devices = await self._repo.list_driver_devices(
                driver_id, states=_DEGRADED_DEVICE_STATES
            )
        except Exception:  # noqa: BLE001 - 恢复探测失败不阻断健康采集
            logger.exception("查询待恢复驱动设备失败 driver=%s", driver_id)
            return
        for device in devices:
            last_error = device.get("last_error")
            reason = str(last_error) if last_error is not None else ""
            if not reason.startswith(_CIRCUIT_REASON_PREFIX):
                continue
            try:
                await self._lifecycle.recover(
                    device["tenant_id"], device["device_id"], actor="driver-runtime"
                )
            except AppError as exc:
                logger.warning(
                    "设备恢复被拒绝 device=%s code=%s reason=%s",
                    device["device_id"],
                    exc.code,
                    exc.message,
                )
                continue
            await self._clear_device_alarm(
                device["tenant_id"], device["device_id"], _CIRCUIT_ALARM_CODE
            )

    # ------------------------------------------------------------------ alerts
    async def _notify_circuit_alert(self, payload: dict[str, Any]) -> None:
        """熔断告警走已配置的通知渠道；未配置 webhook 时仍通过事件/告警通道留痕。"""
        if self._notifier is None:
            return
        channels = list(self._notifier.handlers.keys())
        if self._notifier.webhook_url and NotificationChannel.WEBHOOK not in channels:
            channels.append(NotificationChannel.WEBHOOK)
        if not channels:
            logger.warning("熔断告警无可用通知渠道，已写入事件/告警通道")
            return
        try:
            await self._notifier.notify(
                level="major",
                title="驱动实例熔断",
                message=f"{payload.get('driverId')}@{payload.get('version')} 连续失败进入 OPEN",
                channels=channels,
                dedupe_key=f"driver-circuit:{payload.get('driverId')}",
                extra=payload,
            )
        except Exception:  # noqa: BLE001 - 通知失败不阻断熔断
            logger.exception("驱动熔断通知投递异常")

    # -------------------------------------------------------------- events ipc
    async def subscribe(
        self,
        tenant_id: UUID,
        instance_id: UUID,
        device_id: UUID,
        *,
        event_types: list[str] | None = None,
    ) -> dict[str, Any]:
        """把订阅语义下发为 JSON IPC 参数；事件回调由核心侧按 deviceId 分发。"""
        instance = await self._require_instance(instance_id)
        supervisor = self._supervisors.get(instance_id)
        if supervisor is None:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例未运行",
                details={"instanceId": str(instance_id)},
            )
        device = await self._registry.get_device(tenant_id, device_id) if self._registry else None
        if device is None:
            raise AppError(
                ErrorCode.DEV_NOT_FOUND, "设备不存在", details={"deviceId": str(device_id)}
            )
        if str(device.get("driver_id")) != str(instance["driver_id"]):
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "设备未绑定到该驱动实例",
                details={
                    "deviceId": str(device_id),
                    "driverId": str(instance["driver_id"]),
                },
            )
        normalized = [str(item) for item in (event_types or [])]
        # 先登记订阅再下发：驱动可能在响应前就推送首帧事件，避免首帧被丢弃。
        subscriptions = self._subscriptions.setdefault(instance_id, {})
        subscriptions[str(device_id)] = {
            "tenant_id": tenant_id,
            "event_types": normalized,
        }
        try:
            result = await supervisor.invoke(
                "subscribe",
                {"deviceId": str(device_id), "eventTypes": normalized},
                timeout_s=self._settings.driver_health_timeout_s,
            )
        except Exception:
            subscriptions.pop(str(device_id), None)
            raise
        await self._audit.append(
            tenant_id,
            actor="api",
            action="driver.instance.subscribe",
            target=f"driver-instance/{instance_id}",
            result="SUCCESS",
            security_critical=False,
            after={"deviceId": str(device_id), "eventTypes": normalized},
        )
        return {
            "instance_id": instance_id,
            "device_id": device_id,
            "event_types": normalized,
            "result": result,
        }

    async def _handle_driver_event(self, instance_id: UUID, message: dict[str, Any]) -> None:
        """处理驱动主动推送的 ``event`` 帧：按 deviceId 分发/落库/上报。

        IPC 只能传 JSON，因此 ``subscribe(device_id, handler)`` 中的 Python callable
        由核心侧订阅表替代；未订阅设备的事件直接丢弃并记录。
        """
        try:
            data = message.get("data")
            if not isinstance(data, dict):
                data = {}
            device_raw = data.get("deviceId") or data.get("device_id")
            subscription = self._subscriptions.get(instance_id, {}).get(str(device_raw or ""))
            if subscription is None:
                logger.debug(
                    "丢弃未订阅设备事件 instance=%s device=%s event=%s",
                    instance_id,
                    device_raw,
                    message.get("event"),
                )
                return
            allowed = subscription.get("event_types") or []
            event_type = str(
                data.get("eventType") or message.get("event") or EventType.TELEMETRY.value
            )
            if event_type not in _EVENT_TYPES:
                event_type = EventType.TELEMETRY.value
            if allowed and event_type not in allowed:
                logger.debug(
                    "丢弃未订阅事件类型 instance=%s device=%s type=%s",
                    instance_id,
                    device_raw,
                    event_type,
                )
                return
            raw_payload = data.get("payload")
            if not isinstance(raw_payload, dict):
                raw_payload = {
                    key: value
                    for key, value in data.items()
                    if key
                    not in (
                        "deviceId",
                        "device_id",
                        "eventType",
                        "eventKey",
                        "level",
                        "deviceTs",
                        "ts",
                    )
                }
            level = str(data.get("level") or AlertLevel.INFO.value)
            if level not in _ALERT_LEVELS:
                level = AlertLevel.INFO.value
            await self._publish_device_event(
                subscription["tenant_id"],
                UUID(str(device_raw)),
                event_type=event_type,
                event_key=str(data.get("eventKey") or message.get("event") or "driver.event"),
                level=level,
                payload=raw_payload,
                device_ts=_parse_ts(data.get("deviceTs") or data.get("ts")),
            )
        except Exception:  # noqa: BLE001 - 事件处理失败不能中断 IPC 读循环
            logger.exception("驱动事件处理异常 instance=%s", instance_id)

    async def _publish_device_event(
        self,
        tenant_id: UUID,
        device_id: UUID,
        *,
        event_type: str,
        event_key: str,
        level: str,
        payload: dict[str, Any],
        device_ts: datetime | None = None,
    ) -> dict[str, Any] | None:
        """把驱动事件写入标准事件表、告警表并分发到订阅/实时通道。"""
        if self._events is None:
            return None
        device = await self._registry.get_device(tenant_id, device_id) if self._registry else None
        if device is None:
            logger.warning("驱动事件设备不存在 tenant=%s device=%s", tenant_id, device_id)
            return None
        now = utcnow()
        envelope = {
            "event_id": uuid7(),
            "tenant_id": tenant_id,
            "device_id": device_id,
            "device_key": str(device.get("device_key") or ""),
            "event_type": event_type,
            "event_key": event_key,
            "level": level,
            "device_ts": device_ts or now,
            "server_ts": now,
            "model_id": str(device.get("model_id") or ""),
            "model_version": "0.0.0",
            "mapping_version": "0.0.0",
            "schema_version": "0.0.0",
            "raw_code": event_key if event_type == EventType.ALARM.value else "",
            "payload": json.dumps(payload, ensure_ascii=False),
            "raw_ref": "",
            "replay_of": None,
            "ingest_version": int(now.timestamp() * 1000),
            "is_current": 1,
        }
        try:
            await self._events.write_event(envelope)
            if event_type == EventType.ALARM.value:
                await self._events.raise_alarm(
                    tenant_id,
                    device_id,
                    code=event_key,
                    level=level,
                    dedupe_key=dedupe_key(tenant_id, device_id, event_key),
                    dedupe_window_sec=300,
                    seen_at=now,
                )
            await self._events.dispatch(envelope)
            if self._channels is not None:
                await self._channels.publish(envelope)
        except Exception:  # noqa: BLE001 - 上报失败不阻断 IPC/采集
            logger.exception(
                "驱动事件上报失败 device=%s event=%s", device_id, event_key
            )
        return envelope

    async def _clear_device_alarm(
        self, tenant_id: UUID, device_id: UUID, code: str
    ) -> None:
        if self._events is None:
            return
        try:
            await self._events.clear_alarm(tenant_id, device_id, code=code)
        except Exception:  # noqa: BLE001 - 恢复通知失败不阻断状态回切
            logger.exception("驱动熔断告警恢复失败 device=%s", device_id)

    # ------------------------------------------------------- collection schedule
    def _start_collection(
        self, instance_id: UUID, driver_id: UUID, config: dict[str, Any]
    ) -> None:
        self._collection_intervals[instance_id] = self._collection_interval(config)
        if instance_id in self._collection_tasks:
            return
        self._collection_wakeups[instance_id] = asyncio.Event()
        task = asyncio.create_task(
            self._collection_loop(instance_id, driver_id),
            name=f"driver-collect-{instance_id}",
        )
        self._collection_tasks[instance_id] = task

    def _stop_collection(self, instance_id: UUID) -> None:
        task = self._collection_tasks.pop(instance_id, None)
        if task is not None:
            task.cancel()
        wakeup = self._collection_wakeups.pop(instance_id, None)
        if wakeup is not None:
            wakeup.set()
        self._collection_intervals.pop(instance_id, None)
        self._subscriptions.pop(instance_id, None)
        self._instance_cells.pop(instance_id, None)
        self._restart_reported.pop(instance_id, None)

    def _collection_interval(self, config: dict[str, Any]) -> float:
        raw = config.get("collectionInterval", config.get("collection_interval"))
        if raw is None:
            return max(0.0, float(self._settings.driver_collection_interval_s))
        try:
            value = float(raw)
        except (TypeError, ValueError):
            return max(0.0, float(self._settings.driver_collection_interval_s))
        return value if value > 0 else 0.0

    async def _collection_loop(self, instance_id: UUID, driver_id: UUID) -> None:
        while not self._closed:
            try:
                wakeup = self._collection_wakeups.get(instance_id)
                if wakeup is None:
                    return
                # 先清事件再读周期：配置变更同时更新周期并置位，避免丢失唤醒。
                wakeup.clear()
                interval = self._collection_intervals.get(instance_id, 0.0)
                if interval <= 0:
                    try:
                        await asyncio.wait_for(wakeup.wait(), timeout=1.0)
                    except TimeoutError:
                        pass
                    continue
                try:
                    await asyncio.wait_for(wakeup.wait(), timeout=interval)
                    continue  # 配置变更唤醒：立即按新周期重排
                except TimeoutError:
                    pass
                supervisor = self._supervisors.get(instance_id)
                if supervisor is None:
                    return
                if supervisor.state is not DriverInstanceState.RUNNING:
                    continue
                await self._collect_once(instance_id, driver_id, supervisor)
            except asyncio.CancelledError:
                raise
            except Exception:  # noqa: BLE001 - 单轮异常不得终止周期调度
                logger.exception("驱动周期采集循环异常 instance=%s", instance_id)
                METRICS.observe_driver_collection(str(driver_id), "loop_failed")
                await asyncio.sleep(1.0)

    async def _collect_once(
        self, instance_id: UUID, driver_id: UUID, supervisor: SandboxSupervisor
    ) -> None:
        cell = self._instance_cells.get(instance_id) or self._settings.cell_id or None
        try:
            devices = await self._repo.list_driver_devices(
                driver_id,
                states=_COLLECTABLE_DEVICE_STATES,
                cell_id=cell,
                limit=self._settings.driver_collection_batch,
            )
        except Exception:  # noqa: BLE001 - 采集目标查询失败等下一轮
            logger.exception("驱动采集设备查询失败 driver=%s", driver_id)
            METRICS.observe_driver_collection(str(driver_id), "query_failed")
            return
        for device in devices:
            try:
                points = await supervisor.invoke(
                    "collect",
                    {"deviceId": str(device["device_id"]), "keys": []},
                    timeout_s=self._settings.driver_health_timeout_s,
                )
            except Exception as exc:  # noqa: BLE001 - 单设备采集失败不影响其他设备
                logger.warning(
                    "驱动采集失败 instance=%s device=%s error=%s",
                    instance_id,
                    device["device_id"],
                    exc,
                )
                METRICS.observe_driver_collection(str(driver_id), "failed")
                continue
            METRICS.observe_driver_collection(str(driver_id), "ok")
            payload = _points_payload(points)
            if not payload:
                continue
            await self._publish_device_event(
                device["tenant_id"],
                device["device_id"],
                event_type=EventType.TELEMETRY.value,
                event_key="collect",
                level=AlertLevel.INFO.value,
                payload=payload,
            )

    # ------------------------------------------------------------- lifecycle api
    async def stop(self, tenant_id: UUID, instance_id: UUID, *, actor: str) -> dict[str, Any]:
        instance = await self._require_instance(instance_id)
        supervisor = self._supervisors.pop(instance_id, None)
        self._stop_collection(instance_id)
        self._init_params.pop(instance_id, None)
        if supervisor is not None:
            await supervisor.stop()
        else:
            await self._repo.update_instance(
                instance_id,
                state=DriverInstanceState.STOPPED.value,
                stopped_at=datetime.now(UTC),
            )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.instance.stop",
            target=f"driver-instance/{instance_id}",
            result="SUCCESS",
            security_critical=True,
            before={"state": instance.get("state")},
            after={"state": DriverInstanceState.STOPPED.value},
        )
        return await self._instance_out(instance_id)

    async def restart(
        self, tenant_id: UUID, instance_id: UUID, *, actor: str
    ) -> dict[str, Any]:
        await self._require_instance(instance_id)
        supervisor = self._supervisors.get(instance_id)
        if supervisor is None:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例不在当前进程管理中，无法重启",
                details={"instanceId": str(instance_id)},
            )
        await self._repo.update_instance(
            instance_id, state=DriverInstanceState.RESTARTING.value
        )
        await supervisor.request_restart()
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.instance.restart",
            target=f"driver-instance/{instance_id}",
            result="SUCCESS",
            security_critical=True,
            after={"state": DriverInstanceState.RESTARTING.value},
        )
        return await self._instance_out(instance_id)

    async def apply_config(
        self,
        tenant_id: UUID,
        instance_id: UUID,
        config: dict[str, Any],
        *,
        actor: str,
    ) -> dict[str, Any]:
        """配置变更推送到驱动：``on_config`` 成功后原子替换重启注入的配置。"""
        instance = await self._require_instance(instance_id)
        supervisor = self._supervisors.get(instance_id)
        if supervisor is None:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例未运行",
                details={"instanceId": str(instance_id)},
            )
        result = await supervisor.invoke(
            "on_config", config, timeout_s=self._settings.driver_health_timeout_s
        )
        init_params = dict(self._init_params.get(instance_id) or {})
        init_params.setdefault("tenantId", str(tenant_id))
        init_params["config"] = config
        self._init_params[instance_id] = init_params
        supervisor.init_params = init_params
        await self._repo.update_instance(
            instance_id,
            init_config={
                "tenantId": init_params.get("tenantId"),
                "config": config,
            },
        )
        interval = self._collection_interval(config)
        self._collection_intervals[instance_id] = interval
        wakeup = self._collection_wakeups.get(instance_id)
        if wakeup is not None:
            wakeup.set()
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="driver.instance.config",
            target=f"driver-instance/{instance_id}",
            result="SUCCESS",
            security_critical=True,
            before={"state": instance.get("state")},
            after={"config": config, "collectionIntervalS": interval},
        )
        return {
            "instance_id": instance_id,
            "collection_interval_s": interval,
            "result": result,
        }

    async def invoke(
        self,
        instance_id: UUID,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_ms: int | None = None,
    ) -> Any:
        if method not in _INVOKABLE_METHODS:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "不支持的驱动方法",
                details={"method": method},
            )
        supervisor = self._supervisors.get(instance_id)
        if supervisor is None:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例未运行",
                details={"instanceId": str(instance_id)},
            )
        return await supervisor.invoke(
            method,
            params or {},
            timeout_s=(timeout_ms / 1000.0) if timeout_ms else None,
        )

    # ----------------------------------------------------------------- query
    async def get(self, instance_id: UUID) -> dict[str, Any]:
        return await self._instance_out(instance_id)

    async def list(
        self,
        *,
        driver_id: UUID | None = None,
        cell_id: str | None = None,
        state: str | None = None,
        limit: int | None = None,
    ) -> list[dict[str, Any]]:
        rows = await self._repo.list_instances(
            driver_id=driver_id, cell_id=cell_id, state=state, limit=limit
        )
        return [self._serialize_instance(row) for row in rows]

    async def health(self, instance_id: UUID, *, limit: int | None = None) -> dict[str, Any]:
        instance = await self._require_instance(instance_id)
        history = await self._repo.list_health(instance_id, limit=limit)
        supervisor = self._supervisors.get(instance_id)
        last_health = instance.get("last_health") or {}
        circuit_state = (
            supervisor.circuit.state.value
            if supervisor is not None
            else str(last_health.get("circuitState", CircuitState.CLOSED.value))
        )
        return {
            "instance_id": instance_id,
            "driver_id": instance["driver_id"],
            "state": instance["state"],
            "circuit_state": circuit_state,
            "restarts": instance.get("restart_count", 0),
            "last_health": last_health,
            "updated_at": instance.get("updated_at"),
            "history": [
                {
                    "ts": row["ts"],
                    "state": row["state"],
                    "metrics": row.get("metrics") or {},
                    "restarts": row.get("restarts", 0),
                }
                for row in history
            ],
        }

    async def shutdown(self) -> None:
        self._closed = True
        for instance_id in list(self._collection_tasks):
            self._stop_collection(instance_id)
        for instance_id, supervisor in list(self._supervisors.items()):
            try:
                await asyncio.wait_for(supervisor.stop(), timeout=15)
            except Exception:  # noqa: BLE001 - 关闭阶段尽力清理
                logger.exception("驱动实例关闭失败 instance=%s", instance_id)
            self._supervisors.pop(instance_id, None)
        self._init_params.clear()
        await self._backend.close()
        await self._oci.close()

    # ---------------------------------------------------------------- helpers
    async def _require_instance(self, instance_id: UUID) -> dict[str, Any]:
        instance = await self._repo.get_instance(instance_id)
        if instance is None:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "驱动实例不存在",
                details={"instanceId": str(instance_id)},
            )
        return instance

    async def _instance_out(self, instance_id: UUID) -> dict[str, Any]:
        return self._serialize_instance(await self._require_instance(instance_id))

    @staticmethod
    def _serialize_instance(row: dict[str, Any]) -> dict[str, Any]:
        return {
            "instance_id": row["instance_id"],
            "driver_id": row["driver_id"],
            "version": row["version"],
            "cell_id": row["cell_id"],
            "state": row["state"],
            "container_id": row.get("container_id"),
            "restart_count": row.get("restart_count", 0),
            "image_digest": row.get("image_digest"),
            "ipc_socket": row.get("ipc_socket"),
            "last_health": row.get("last_health"),
            "last_error": row.get("last_error"),
            "started_at": row.get("started_at"),
            "stopped_at": row.get("stopped_at"),
            "updated_at": row.get("updated_at"),
        }


def _points_payload(points: Any) -> dict[str, Any]:
    if isinstance(points, dict):
        points = [points]
    if not isinstance(points, list):
        return {}
    payload: dict[str, Any] = {}
    for item in points:
        if not isinstance(item, dict):
            continue
        key = item.get("key") or item.get("pointKey") or item.get("name")
        if not key:
            continue
        payload[str(key)] = item.get("value")
    return payload


def _parse_ts(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo else value.replace(tzinfo=UTC)
    if isinstance(value, (int, float)):
        seconds = float(value)
        if seconds > 1e11:  # 毫秒时间戳
            seconds /= 1000.0
        try:
            return datetime.fromtimestamp(seconds, tz=UTC)
        except (OSError, OverflowError, ValueError):
            return None
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None
