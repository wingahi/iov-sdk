"""驱动沙箱监督：启动、健康采集、崩溃自动拉起、指数退避与熔断（《05》§1.3 / FR-17/22）。

状态机：STARTING → RUNNING → (DEGRADED/RESTARTING) → RUNNING，连续失败进入 OPEN；
OPEN 持续 ``open_seconds`` 后转 HALF_OPEN 放行一次探测，连续健康 ``recovery_seconds``
后恢复 CLOSED。整个过程不阻塞平台核心事件循环。
"""

from __future__ import annotations

import asyncio
import logging
import random
import time
from dataclasses import dataclass
from enum import Enum
from typing import Any, Awaitable, Callable

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.sandbox.backend import ContainerBackend, RuntimeStatus, SandboxSpec
from iov_sdk.modules.sandbox.ipc import DriverHello, DriverIpcServer

logger = logging.getLogger("iov.driver.supervisor")


class DriverInstanceState(str, Enum):
    STARTING = "STARTING"
    RUNNING = "RUNNING"
    DEGRADED = "DEGRADED"
    RESTARTING = "RESTARTING"
    OPEN = "OPEN"
    STOPPED = "STOPPED"
    FAILED = "FAILED"


class CircuitState(str, Enum):
    CLOSED = "CLOSED"
    HALF_OPEN = "HALF_OPEN"
    OPEN = "OPEN"


@dataclass
class DriverCircuit:
    threshold: int = 5
    open_seconds: float = 30.0
    recovery_seconds: float = 60.0
    state: CircuitState = CircuitState.CLOSED
    consecutive_failures: int = 0
    opened_at: float = 0.0
    healthy_since: float | None = None

    def allow(self) -> bool:
        if self.state is CircuitState.OPEN:
            if time.monotonic() - self.opened_at >= self.open_seconds:
                self.state = CircuitState.HALF_OPEN
                self.healthy_since = None
                return True
            return False
        return True

    def record_failure(self) -> CircuitState:
        self.consecutive_failures += 1
        self.healthy_since = None
        if (
            self.state is CircuitState.HALF_OPEN
            or self.consecutive_failures >= self.threshold
        ):
            self.state = CircuitState.OPEN
            self.opened_at = time.monotonic()
        return self.state

    def record_success(self) -> CircuitState:
        now = time.monotonic()
        self.consecutive_failures = 0
        if self.state is CircuitState.HALF_OPEN:
            if self.healthy_since is None:
                self.healthy_since = now
            if now - self.healthy_since >= self.recovery_seconds:
                self.state = CircuitState.CLOSED
                self.healthy_since = None
        return self.state

    def force_closed(self) -> None:
        self.state = CircuitState.CLOSED
        self.consecutive_failures = 0
        self.healthy_since = None

    @property
    def state_code(self) -> int:
        return {
            CircuitState.CLOSED: 0,
            CircuitState.HALF_OPEN: 1,
            CircuitState.OPEN: 2,
        }[self.state]


@dataclass
class SupervisorConfig:
    health_interval_s: float = 15.0
    health_timeout_s: float = 5.0
    health_failure_threshold: int = 3
    start_timeout_s: float = 60.0
    backoff_min_s: float = 0.5
    backoff_max_s: float = 30.0
    backoff_jitter_s: float = 0.5
    exit_poll_s: float = 1.0


StateCallback = Callable[[DriverInstanceState, str | None], Awaitable[None]]
HealthCallback = Callable[[dict[str, Any]], Awaitable[None]]
AlertCallback = Callable[[str, dict[str, Any]], Awaitable[None]]


class SandboxSupervisor:
    def __init__(
        self,
        spec: SandboxSpec,
        backend: ContainerBackend,
        *,
        circuit: DriverCircuit,
        config: SupervisorConfig,
        on_state: StateCallback,
        on_health: HealthCallback,
        on_alert: AlertCallback | None = None,
        on_event: Callable[[dict[str, Any]], Awaitable[None] | None] | None = None,
        on_container: Callable[[str | None], Awaitable[None]] | None = None,
        init_params: dict[str, Any] | None = None,
    ) -> None:
        self.spec = spec
        self.backend = backend
        self.circuit = circuit
        self.config = config
        self.on_state = on_state
        self.on_health = on_health
        self.on_alert = on_alert
        self.on_event = on_event
        # 容器/进程 ID 变化时回写 DB，后端重启后据此对账已有实例。
        self.on_container = on_container
        # 每次拉起（含崩溃重启）都用同一份配置/短期凭据重新 init，避免重启后未初始化。
        self.init_params = init_params
        self.state = DriverInstanceState.STOPPED
        self.container_id: str | None = None
        self.ipc: DriverIpcServer | None = None
        self.hello: DriverHello | None = None
        self.restart_count = 0
        self.last_health: dict[str, Any] = {}
        self.last_error: str | None = None
        self._last_exit_code: int | None = None
        self._monitor_task: asyncio.Task[Any] | None = None
        self._stop_event = asyncio.Event()
        self._restart_event = asyncio.Event()

    # ------------------------------------------------------------- lifecycle
    async def start_initial(self) -> dict[str, Any]:
        """同步完成第一次启动；失败显式抛出 DRV_LOAD_FAILED，不留下后台任务。"""
        try:
            health = await self._start_once()
        except Exception as exc:
            self.last_error = str(exc)
            self.circuit.record_failure()
            await self._set_state(
                DriverInstanceState.FAILED,
                f"initial start failed: {exc}" if not isinstance(exc, AppError) else exc.message,
            )
            await self._notify_open_if_needed()
            raise
        self._monitor_task = asyncio.create_task(self._monitor(), name=f"driver-monitor-{self.spec.instance_id}")
        return health

    async def _start_once(self) -> dict[str, Any]:
        await self._set_state(DriverInstanceState.STARTING, "starting sandbox")
        await self._cleanup_container()
        server = DriverIpcServer(
            self.spec.ipc_socket,
            expected_version=self.spec.ipc_version,
            on_event=self.on_event,
        )
        await server.start()
        self.ipc = server
        container_id = await self.backend.create(self.spec)
        self.container_id = container_id
        await self._persist_container()
        await self.backend.start(container_id)
        hello = await server.wait_hello(self.config.start_timeout_s)
        self.hello = hello
        if self.init_params is not None:
            await server.call("init", self.init_params, timeout_s=self.config.start_timeout_s)
        health = await server.call("health", {}, timeout_s=self.config.health_timeout_s)
        if not isinstance(health, dict):
            health = {"state": "RUNNING"}
        await self._record_health(health)
        # 启动成功不重置连续崩溃计数：只有后续健康检查持续成功才恢复，
        # 否则“崩溃→拉起→再崩溃”的循环永远无法触发熔断。
        self.last_error = None
        await self._set_state(DriverInstanceState.RUNNING, "driver ready")
        return health

    async def stop(self) -> None:
        self._stop_event.set()
        self._restart_event.set()
        if self._monitor_task is not None:
            self._monitor_task.cancel()
            try:
                await self._monitor_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._monitor_task = None
        await self._cleanup_container()
        await self._set_state(DriverInstanceState.STOPPED, "stopped")

    async def request_restart(self) -> None:
        self.circuit.force_closed()
        self._restart_event.set()
        if self._monitor_task is None:
            self._monitor_task = asyncio.create_task(
                self._monitor(), name=f"driver-monitor-{self.spec.instance_id}"
            )

    async def invoke(
        self, method: str, params: dict[str, Any] | None = None, *, timeout_s: float | None = None
    ) -> Any:
        if self.ipc is None or self.state is not DriverInstanceState.RUNNING:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动实例未运行",
                details={"instanceId": self.spec.instance_id, "state": self.state.value},
            )
        return await self.ipc.call(
            method, params, timeout_s=timeout_s or self.config.health_timeout_s
        )

    # ---------------------------------------------------------------- monitor
    async def _monitor(self) -> None:
        while not self._stop_event.is_set():
            if self.container_id is None:
                if not await self._restart_loop():
                    break
                continue
            reason = await self._watch(self.container_id)
            if self._stop_event.is_set():
                break
            self._restart_event.clear()
            if reason != "manual-restart":
                self.restart_count += 1
                self.last_error = reason
                self.circuit.record_failure()
                await self._record_health(
                    {"state": "CRASHED", "reason": reason, "exitCode": self._last_exit_code}
                )
                await self._notify_open_if_needed()
            await self._cleanup_container()
            await self._set_state(DriverInstanceState.RESTARTING, reason)
            if not await self._restart_loop():
                break

    async def _watch(self, container_id: str) -> str:
        """同时轮询容器退出与健康；返回重启原因。"""
        health_failures = 0
        next_health = time.monotonic()
        exit_task = asyncio.create_task(self.backend.wait_exit(container_id))
        try:
            while not self._stop_event.is_set():
                if self._restart_event.is_set():
                    return "manual-restart"
                done, _ = await asyncio.wait(
                    {exit_task}, timeout=self.config.exit_poll_s
                )
                if exit_task in done:
                    code = exit_task.result()
                    self._last_exit_code = code
                    status = await self.backend.inspect(container_id)
                    suffix = " oom_killed" if status.oom_killed else ""
                    return f"container exited code={code}{suffix}"
                if time.monotonic() >= next_health:
                    next_health = time.monotonic() + self.config.health_interval_s
                    try:
                        health = await self.ipc.call(  # type: ignore[union-attr]
                            "health", {}, timeout_s=self.config.health_timeout_s
                        )
                        if not isinstance(health, dict):
                            health = {"state": "RUNNING"}
                        health_failures = 0
                        await self._record_health(health)
                        self.circuit.record_success()
                    except Exception as exc:  # noqa: BLE001 - 健康失败按崩溃处理
                        health_failures += 1
                        logger.warning(
                            "驱动健康检查失败 instance=%s failures=%s error=%s",
                            self.spec.instance_id,
                            health_failures,
                            exc,
                        )
                        if health_failures >= self.config.health_failure_threshold:
                            return f"health check failed {health_failures} times: {exc}"
            return "stopped"
        finally:
            if not exit_task.done():
                exit_task.cancel()
                try:
                    await exit_task
                except (asyncio.CancelledError, Exception):  # noqa: BLE001
                    pass

    async def _restart_loop(self) -> bool:
        """按熔断窗口与指数退避反复拉起；返回 False 表示已停止。"""
        while not self._stop_event.is_set():
            if not self.circuit.allow():
                await self._set_state(DriverInstanceState.OPEN, "circuit open")
                await self._sleep(min(self.config.exit_poll_s, 1.0))
                continue
            try:
                health = await self._start_once()
                logger.info("驱动实例已拉起 instance=%s health=%s", self.spec.instance_id, health)
                return True
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 继续尝试直至熔断
                # 启动失败同样是一次“拉起尝试”，必须计入重启次数，
                # 否则指标/DB 会低估实际重启，熔断窗口也无法被观测。
                self.restart_count += 1
                self.last_error = str(exc)
                self.circuit.record_failure()
                await self._cleanup_container()
                await self._record_health(
                    {"state": "FAILED", "reason": str(exc), "restarts": self.restart_count}
                )
                await self._notify_open_if_needed()
                await self._set_state(
                    DriverInstanceState.OPEN
                    if self.circuit.state is CircuitState.OPEN
                    else DriverInstanceState.DEGRADED,
                    str(exc),
                )
                if self._stop_event.is_set():
                    return False
                await self._sleep(self._backoff_seconds())
        return False

    def _backoff_seconds(self) -> float:
        attempt = max(self.circuit.consecutive_failures, 1)
        value = min(self.config.backoff_max_s, self.config.backoff_min_s * (2 ** (attempt - 1)))
        return value + random.uniform(0, self.config.backoff_jitter_s)

    async def _sleep(self, seconds: float) -> None:
        if self._stop_event.is_set() or self._restart_event.is_set():
            return
        stop_wait = asyncio.create_task(self._stop_event.wait())
        restart_wait = asyncio.create_task(self._restart_event.wait())
        try:
            await asyncio.wait(
                {stop_wait, restart_wait},
                timeout=seconds,
                return_when=asyncio.FIRST_COMPLETED,
            )
        finally:
            for task in (stop_wait, restart_wait):
                if not task.done():
                    task.cancel()
                    try:
                        await task
                    except (asyncio.CancelledError, Exception):  # noqa: BLE001
                        pass

    async def _cleanup_container(self) -> None:
        if self.container_id is not None:
            try:
                await self.backend.stop(self.container_id)
                await self.backend.remove(self.container_id)
            except Exception:  # noqa: BLE001 - 清理失败不阻断状态推进
                logger.exception("驱动容器清理失败 instance=%s", self.spec.instance_id)
            self.container_id = None
            await self._persist_container()
        if self.ipc is not None:
            await self.ipc.close()
            self.ipc = None

    async def _persist_container(self) -> None:
        if self.on_container is None:
            return
        try:
            await self.on_container(self.container_id)
        except Exception:  # noqa: BLE001 - 持久化失败不能中断监督循环
            logger.exception("驱动容器 ID 持久化失败 instance=%s", self.spec.instance_id)

    async def _record_health(self, health: dict[str, Any]) -> None:
        metrics = dict(health)
        try:
            runtime_stats = (
                await self.backend.stats(self.container_id) if self.container_id else {}
            )
        except Exception:  # noqa: BLE001 - 指标采集失败不阻断健康
            runtime_stats = {}
        merged = {**runtime_stats, **metrics}
        merged.setdefault("restarts", self.restart_count)
        merged.setdefault("circuitState", self.circuit.state.value)
        merged.setdefault("consecutiveFailures", self.circuit.consecutive_failures)
        self.last_health = merged
        await self.on_health(merged)

    async def _set_state(self, state: DriverInstanceState, reason: str | None = None) -> None:
        if self.state is state and reason is None:
            return
        self.state = state
        await self.on_state(state, reason)

    async def _notify_open_if_needed(self) -> None:
        if self.circuit.state is not CircuitState.OPEN:
            return
        await self._set_state(DriverInstanceState.OPEN, "circuit open")
        if self.on_alert is not None:
            await self.on_alert(
                "driver.circuit_open",
                {
                    "instanceId": self.spec.instance_id,
                    "driverId": self.spec.driver_id,
                    "version": self.spec.version,
                    "restarts": self.restart_count,
                    "lastError": self.last_error,
                },
            )

    @property
    def status(self) -> RuntimeStatus:
        return RuntimeStatus(running=self.state is DriverInstanceState.RUNNING)
