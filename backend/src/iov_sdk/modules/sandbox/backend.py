"""沙箱运行时后端：Docker（OCI 容器）与受资源限制的本地进程。

生产必须使用 Docker 后端；进程后端只用于本地联调与 CI（无 Docker daemon 时），
同样执行 CPU/内存/句柄/线程配额与 IPC 隔离，但不提供网络/文件系统内核级隔离。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import time
import urllib.parse
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

import httpx

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.sandbox.oci import OciReference, encode_registry_auth
from iov_sdk.modules.sandbox.policy import (
    EgressRule,
    firewall_commands,
    firewall_delete_commands,
    parse_egress_rules,
)

logger = logging.getLogger("iov.driver.sandbox")


@dataclass(frozen=True)
class SandboxLimits:
    cpu: float = 0.5
    memory_mib: int = 512
    max_open_files: int = 4096
    max_threads: int = 512
    tmpfs_mib: int = 64


@dataclass(frozen=True)
class SandboxSpec:
    instance_id: str
    driver_id: str
    version: str
    image: str
    image_digest: str
    entrypoint: str
    ipc_version: str
    ipc_socket: str
    limits: SandboxLimits
    network_allow: tuple[str, ...] = ()
    serial_devices: tuple[str, ...] = ()
    usb_devices: tuple[str, ...] = ()
    env: dict[str, str] = field(default_factory=dict)
    labels: dict[str, str] = field(default_factory=dict)
    readonly_rootfs: bool = True
    network_name: str = ""
    ipc_host_dir: str = ""
    log_dir: str = ""


@dataclass
class RuntimeStatus:
    running: bool
    exit_code: int | None = None
    oom_killed: bool = False
    started_at: str | None = None
    finished_at: str | None = None
    image_digest: str | None = None


class ContainerBackend(Protocol):
    name: str

    async def pull(self, reference: OciReference, expected_digest: str | None) -> str: ...

    async def local_image_digest(
        self, reference: OciReference, expected_digest: str | None = None
    ) -> str | None: ...

    async def create(self, spec: SandboxSpec) -> str: ...

    async def start(self, container_id: str) -> None: ...

    async def stop(self, container_id: str, *, timeout_s: float = 10.0) -> None: ...

    async def remove(self, container_id: str) -> None: ...

    async def inspect(self, container_id: str) -> RuntimeStatus: ...

    async def wait_exit(self, container_id: str) -> int | None: ...

    async def stats(self, container_id: str) -> dict[str, Any]: ...

    async def logs(self, container_id: str, *, tail: int = 200) -> str: ...

    async def close(self) -> None: ...


def _to_bytes_mib(value: int) -> int:
    return int(value * 1024 * 1024)


def immutable_image_reference(image: str, digest: str) -> str:
    """把 tag 引用转换为 ``repository@sha256:...``，避免创建容器时 tag 漂移。"""
    if image.startswith("oci://"):
        image = image[len("oci://") :]
    if not digest:
        return image
    base = image.split("@", 1)[0]
    slash = base.rfind("/")
    colon = base.rfind(":")
    if colon > slash:
        base = base[:colon]
    return f"{base}@{digest}"


class DockerBackend:
    """Docker Engine API（Unix socket）实现，不依赖 docker CLI / SDK。"""

    name = "docker"

    def __init__(
        self,
        socket_path: str = "/var/run/docker.sock",
        *,
        timeout_s: float = 120.0,
        registry_username: str = "",
        registry_password: str = "",
    ) -> None:
        self.socket_path = socket_path
        self.timeout_s = timeout_s
        self.registry_username = registry_username
        self.registry_password = registry_password
        self._client: httpx.AsyncClient | None = None
        # 网络白名单：create 时记录待落实规则，start 时在容器暂停状态下连接 egress
        # 网络并写入防火墙规则，避免出现“先联网、后限流”的敞口窗口。
        self._egress: dict[str, tuple[str, tuple[EgressRule, ...]]] = {}
        self._firewall_rules: dict[str, list[list[str]]] = {}

    def _http(self) -> httpx.AsyncClient:
        if self._client is None:
            if not os.path.exists(self.socket_path):
                raise AppError(
                    ErrorCode.DRV_LOAD_FAILED,
                    "Docker daemon socket 不存在",
                    details={"socket": self.socket_path},
                )
            transport = httpx.AsyncHTTPTransport(uds=self.socket_path)
            self._client = httpx.AsyncClient(
                transport=transport, base_url="http://docker", timeout=self.timeout_s
            )
        return self._client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def _json(
        self, method: str, path: str, *, params: dict[str, Any] | None = None, body: Any = None
    ) -> Any:
        response = await self._http().request(method, path, params=params, json=body)
        if response.status_code >= 400:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "Docker Engine API 调用失败",
                details={
                    "method": method,
                    "path": path,
                    "status": response.status_code,
                    "body": response.text[:500],
                },
            )
        if not response.content:
            return {}
        try:
            return response.json()
        except json.JSONDecodeError:
            return {"raw": response.text}

    async def pull(self, reference: OciReference, expected_digest: str | None) -> str:
        # 已有解析结果时必须按 digest 拉取，不能在 pull 阶段继续使用 tag。
        if expected_digest:
            params = {"fromImage": f"{reference.image_name}@{expected_digest}"}
        elif reference.digest:
            params = {"fromImage": reference.pull_name}
        else:
            params = {"fromImage": reference.image_name}
            if reference.tag:
                params["tag"] = reference.tag
        headers = {}
        auth = encode_registry_auth(
            self.registry_username, self.registry_password, reference.registry
        )
        if auth:
            headers["X-Registry-Auth"] = auth
        async with self._http().stream(
            "POST", "/images/create", params=params, headers=headers
        ) as response:
            if response.status_code >= 400:
                text = (await response.aread()).decode("utf-8", errors="replace")
                raise AppError(
                    ErrorCode.DRV_LOAD_FAILED,
                    "OCI 镜像拉取失败",
                    details={"image": params["fromImage"], "status": response.status_code, "body": text[:500]},
                )
            async for line in response.aiter_lines():
                if not line:
                    continue
                try:
                    payload = json.loads(line)
                except json.JSONDecodeError:
                    continue
                if payload.get("error"):
                    raise AppError(
                        ErrorCode.DRV_LOAD_FAILED,
                        "OCI 镜像拉取失败",
                        details={"image": params["fromImage"], "error": payload["error"]},
                    )
        inspect_ref = (
            f"{reference.image_name}@{expected_digest}" if expected_digest else reference.pull_name
        )
        inspect_name = urllib.parse.quote(inspect_ref, safe="")
        image = await self._json("GET", f"/images/{inspect_name}/json")
        repo_digests = image.get("RepoDigests") or []
        if expected_digest:
            if not any(str(item).endswith(expected_digest) for item in repo_digests):
                raise AppError(
                    ErrorCode.DRV_SIGNATURE_INVALID,
                    "拉取镜像 digest 与 manifest 不一致",
                    details={
                        "expected": expected_digest,
                        "repoDigests": repo_digests,
                        "imageId": image.get("Id"),
                    },
                )
        return expected_digest or (repo_digests[0].split("@", 1)[-1] if repo_digests else str(image.get("Id", "")))

    async def local_image_digest(
        self, reference: OciReference, expected_digest: str | None = None
    ) -> str | None:
        """查询本地镜像 digest；不存在时返回 None（不触发远程拉取）。"""
        inspect_ref = (
            f"{reference.image_name}@{expected_digest}" if expected_digest else reference.pull_name
        )
        name = urllib.parse.quote(inspect_ref, safe="")
        response = await self._http().get(f"/images/{name}/json")
        if response.status_code == 404:
            return None
        if response.status_code >= 400:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "Docker 本地镜像查询失败",
                details={"image": inspect_ref, "status": response.status_code},
            )
        image = response.json()
        digests = [
            str(item).split("@", 1)[-1] for item in (image.get("RepoDigests") or [])
        ]
        if expected_digest:
            return expected_digest if expected_digest in digests else None
        return digests[0] if digests else None

    async def create(self, spec: SandboxSpec) -> str:
        ipc_dir = str(Path(spec.ipc_socket).parent)
        host_dir = spec.ipc_host_dir or ipc_dir
        binds = [f"{host_dir}:{ipc_dir}:rw"]
        if spec.log_dir:
            Path(spec.log_dir).mkdir(parents=True, exist_ok=True)
            binds.append(f"{spec.log_dir}:{spec.log_dir}:rw")
        env = {
            "IOV_DRIVER_IPC_SOCKET": spec.ipc_socket,
            "IOV_DRIVER_INSTANCE_ID": spec.instance_id,
            "IOV_DRIVER_PROTOCOL_VERSION": spec.ipc_version,
            "IOV_DRIVER_ID": spec.driver_id,
            "IOV_DRIVER_VERSION": spec.version,
            **spec.env,
        }
        devices = [
            {"PathOnHost": path, "PathInContainer": path, "CgroupPermissions": "rwm"}
            for path in (*spec.serial_devices, *spec.usb_devices)
        ]
        egress_rules: tuple[EgressRule, ...] = ()
        if spec.network_allow:
            egress_rules = parse_egress_rules(spec.network_allow)
            if not spec.network_name:
                raise AppError(
                    ErrorCode.DRV_LOAD_FAILED,
                    "驱动声明了网络白名单但未配置 egress 网络",
                    details={"instanceId": spec.instance_id, "networkAllow": list(spec.network_allow)},
                )
        # 先以 none 启动，待容器暂停后再连接 egress 网络并下发 CIDR+端口规则，
        # 避免容器在规则生效前获得不受限网络。
        network_mode = "none"
        host_config: dict[str, Any] = {
            "Binds": binds,
            "Memory": _to_bytes_mib(spec.limits.memory_mib),
            "MemorySwap": _to_bytes_mib(spec.limits.memory_mib),
            "NanoCpus": int(spec.limits.cpu * 1_000_000_000),
            "PidsLimit": spec.limits.max_threads,
            "Ulimits": [
                {
                    "Name": "nofile",
                    "Soft": spec.limits.max_open_files,
                    "Hard": spec.limits.max_open_files,
                }
            ],
            "ReadonlyRootfs": spec.readonly_rootfs,
            "Tmpfs": {"/tmp": f"size={spec.limits.tmpfs_mib}m,mode=1777"},
            "NetworkMode": network_mode,
            "CapDrop": ["ALL"],
            "SecurityOpt": ["no-new-privileges:true"],
            "AutoRemove": False,
            "Devices": devices,
            "LogConfig": {
                "Type": "json-file",
                "Config": {"max-size": "10m", "max-file": "3"},
            },
        }
        image = immutable_image_reference(spec.image, spec.image_digest)
        labels = {
            "iov.driver.id": spec.driver_id,
            "iov.driver.version": spec.version,
            "iov.driver.instance": spec.instance_id,
            **spec.labels,
        }
        if egress_rules:
            labels["iov.egress.allow"] = json.dumps(
                [rule.render() for rule in egress_rules], ensure_ascii=False
            )
        config: dict[str, Any] = {
            "Image": image,
            "Entrypoint": [spec.entrypoint],
            "Env": [f"{key}={value}" for key, value in env.items()],
            "Labels": labels,
            "HostConfig": host_config,
        }
        name = f"iov-driver-{spec.instance_id}"
        result = await self._json(
            "POST", "/containers/create", params={"name": name}, body=config
        )
        container_id = result.get("Id")
        if not container_id:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "Docker 未返回容器 ID",
                details={"instanceId": spec.instance_id},
            )
        if egress_rules:
            self._egress[str(container_id)] = (spec.network_name, egress_rules)
        return str(container_id)

    async def start(self, container_id: str) -> None:
        await self._json("POST", f"/containers/{container_id}/start")
        pending = self._egress.get(container_id)
        if pending is None:
            return
        network_name, rules = pending
        try:
            await self._enforce_egress(container_id, network_name, rules)
        except Exception:
            # 规则未落实前绝不能让容器继续以可出网状态运行。
            self._egress.pop(container_id, None)
            await self.stop(container_id)
            try:
                await self._json(
                    "DELETE", f"/containers/{container_id}", params={"force": "true", "v": "true"}
                )
            except AppError:
                pass
            raise

    async def _enforce_egress(
        self, container_id: str, network_name: str, rules: tuple[EgressRule, ...]
    ) -> None:
        """暂停容器后接入 egress 网络并下发默认拒绝 + CIDR/端口放行规则。"""
        await self._json("POST", f"/containers/{container_id}/pause")
        commands: list[list[str]] = []
        try:
            network = urllib.parse.quote(network_name, safe="")
            await self._json(
                "POST",
                f"/networks/{network}/connect",
                body={"Container": container_id},
            )
            data = await self._json("GET", f"/containers/{container_id}/json")
            endpoints = (data.get("NetworkSettings") or {}).get("Networks") or {}
            endpoint = endpoints.get(network_name) or {}
            ipv4 = str(endpoint.get("IPAddress") or "")
            ipv6 = str(endpoint.get("GlobalIPv6Address") or "")
            comment = f"iov-driver-{container_id[:12]}"
            if any(not rule.is_ipv6 for rule in rules):
                if not ipv4:
                    raise AppError(
                        ErrorCode.DRV_LOAD_FAILED,
                        "egress 网络未分配 IPv4 地址，无法落实网络白名单",
                        details={"containerId": container_id, "network": network_name},
                    )
                commands.extend(firewall_commands(ipv4, rules, comment=comment))
            if any(rule.is_ipv6 for rule in rules):
                if not ipv6:
                    raise AppError(
                        ErrorCode.DRV_LOAD_FAILED,
                        "egress 网络未分配 IPv6 地址，无法落实网络白名单",
                        details={"containerId": container_id, "network": network_name},
                    )
                commands.extend(firewall_commands(ipv6, rules, comment=comment))
            for command in commands:
                await self._run_firewall(command)
        except Exception:
            for command in firewall_delete_commands(commands):
                try:
                    await self._run_firewall(command)
                except AppError:
                    pass
            raise
        finally:
            try:
                await self._json("POST", f"/containers/{container_id}/unpause")
            except AppError:
                pass
        self._firewall_rules[container_id] = commands

    @staticmethod
    async def _run_firewall(command: list[str]) -> None:
        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except FileNotFoundError as exc:
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "主机缺少防火墙工具，无法落实网络白名单",
                details={"command": command[0]},
            ) from exc
        _, stderr = await process.communicate()
        if process.returncode != 0:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "网络白名单防火墙规则下发失败",
                details={
                    "command": command,
                    "stderr": stderr.decode("utf-8", errors="replace")[-500:],
                },
            )

    async def stop(self, container_id: str, *, timeout_s: float = 10.0) -> None:
        try:
            await self._json(
                "POST", f"/containers/{container_id}/stop", params={"t": int(timeout_s)}
            )
        except AppError:
            return

    async def remove(self, container_id: str) -> None:
        self._egress.pop(container_id, None)
        commands = self._firewall_rules.pop(container_id, None)
        if commands:
            for command in firewall_delete_commands(commands):
                try:
                    await self._run_firewall(command)
                except AppError as exc:
                    logger.warning(
                        "网络白名单规则清理失败 container=%s error=%s",
                        container_id,
                        exc.message,
                    )
        try:
            await self._json(
                "DELETE", f"/containers/{container_id}", params={"force": "true", "v": "true"}
            )
        except AppError:
            return

    async def inspect(self, container_id: str) -> RuntimeStatus:
        data = await self._json("GET", f"/containers/{container_id}/json")
        state = data.get("State") or {}
        return RuntimeStatus(
            running=bool(state.get("Running")),
            exit_code=state.get("ExitCode"),
            oom_killed=bool(state.get("OOMKilled")),
            started_at=state.get("StartedAt"),
            finished_at=state.get("FinishedAt"),
        )

    async def wait_exit(self, container_id: str) -> int | None:
        while True:
            status = await self.inspect(container_id)
            if not status.running:
                return status.exit_code
            await asyncio.sleep(1.0)

    async def stats(self, container_id: str) -> dict[str, Any]:
        data = await self._json(
            "GET", f"/containers/{container_id}/stats", params={"stream": "false"}
        )
        cpu = (data.get("cpu_stats") or {}).get("cpu_usage") or {}
        pre_cpu = (data.get("precpu_stats") or {}).get("cpu_usage") or {}
        cpu_delta = float(cpu.get("total_usage", 0)) - float(pre_cpu.get("total_usage", 0))
        system_delta = float((data.get("cpu_stats") or {}).get("system_cpu_usage", 0)) - float(
            (data.get("precpu_stats") or {}).get("system_cpu_usage", 0)
        )
        online = int((data.get("cpu_stats") or {}).get("online_cpus", 1) or 1)
        cpu_percent = (cpu_delta / system_delta * online * 100.0) if system_delta > 0 else 0.0
        memory = data.get("memory_stats") or {}
        usage = int(memory.get("usage", 0))
        cache = int((memory.get("stats") or {}).get("cache", 0))
        return {
            "cpuPercent": round(cpu_percent, 3),
            "memoryMb": round(max(usage - cache, 0) / (1024 * 1024), 3),
            "pids": int((data.get("pids_stats") or {}).get("current", 0)),
        }

    async def logs(self, container_id: str, *, tail: int = 200) -> str:
        response = await self._http().get(
            f"/containers/{container_id}/logs",
            params={"stdout": "1", "stderr": "1", "tail": str(tail)},
        )
        if response.status_code >= 400:
            return ""
        raw = response.content
        chunks: list[bytes] = []
        index = 0
        while index + 8 <= len(raw):
            header = raw[index : index + 8]
            size = int.from_bytes(header[4:8], "big")
            index += 8
            chunks.append(raw[index : index + size])
            index += size
        if not chunks:
            return raw.decode("utf-8", errors="replace")
        return b"".join(chunks).decode("utf-8", errors="replace")


class ProcessBackend:
    """本地进程后端：同一套资源配额 + IPC，便于无 Docker 环境联调/CI。"""

    name = "process"

    def __init__(self, *, process_root: str = "") -> None:
        self.process_root = process_root
        self._processes: dict[str, asyncio.subprocess.Process] = {}
        self._logs: dict[str, Path] = {}
        self._exit_waiters: dict[str, asyncio.Future[int | None]] = {}
        self._cpu_prev: dict[str, tuple[float, float]] = {}

    async def pull(self, reference: OciReference, expected_digest: str | None) -> str:
        # 进程后端只运行本地入口，不具备镜像/网络隔离能力；显式拒绝而不是静默空操作。
        raise AppError(
            ErrorCode.DRV_UNSUPPORTED,
            "process 后端不支持 OCI 镜像拉取",
            details={"image": reference.pull_name, "digest": expected_digest},
        )

    async def local_image_digest(
        self, reference: OciReference, expected_digest: str | None = None
    ) -> str | None:
        # 进程后端没有本地镜像概念，返回已知 digest（可能为空）以支持 pull_policy=never。
        return expected_digest or reference.digest or ""

    def _resolve_entrypoint(self, entrypoint: str) -> str:
        path = Path(entrypoint)
        if path.is_absolute() and path.exists():
            return str(path)
        if self.process_root:
            candidate = Path(self.process_root) / entrypoint
            if candidate.exists():
                return str(candidate)
        raise AppError(
            ErrorCode.DRV_LOAD_FAILED,
            "驱动入口不存在",
            details={"entrypoint": entrypoint, "processRoot": self.process_root},
        )

    async def create(self, spec: SandboxSpec) -> str:
        if spec.network_allow:
            # 本地进程无法按 CIDR+端口做内核级出网限制，不能假装白名单已生效。
            raise AppError(
                ErrorCode.DRV_UNSUPPORTED,
                "process 后端不支持网络白名单",
                details={"instanceId": spec.instance_id, "networkAllow": list(spec.network_allow)},
            )
        entry = self._resolve_entrypoint(spec.entrypoint)
        command = [sys.executable, entry] if entry.endswith(".py") else [entry]
        env = {
            **os.environ,
            "IOV_DRIVER_IPC_SOCKET": spec.ipc_socket,
            "IOV_DRIVER_INSTANCE_ID": spec.instance_id,
            "IOV_DRIVER_PROTOCOL_VERSION": spec.ipc_version,
            "IOV_DRIVER_ID": spec.driver_id,
            "IOV_DRIVER_VERSION": spec.version,
            **spec.env,
        }
        log_dir = Path(spec.log_dir or "/tmp/iov-sdk-driver-logs")
        log_dir.mkdir(parents=True, exist_ok=True)
        log_path = log_dir / f"{spec.instance_id}.log"
        log_handle = open(log_path, "ab", buffering=0)  # noqa: SIM115 - 子进程生命周期持有
        try:
            process = await asyncio.create_subprocess_exec(
                *command,
                env=env,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=log_handle,
                stderr=asyncio.subprocess.STDOUT,
                start_new_session=True,
                preexec_fn=self._limit_fn(spec.limits),
            )
        finally:
            log_handle.close()
        self._processes[spec.instance_id] = process
        self._logs[spec.instance_id] = log_path
        self._exit_waiters[spec.instance_id] = asyncio.get_running_loop().create_future()
        asyncio.create_task(self._watch_exit(spec.instance_id, process))
        return spec.instance_id

    async def _watch_exit(self, instance_id: str, process: asyncio.subprocess.Process) -> None:
        code = await process.wait()
        waiter = self._exit_waiters.get(instance_id)
        if waiter is not None and not waiter.done():
            waiter.set_result(code)

    @staticmethod
    def _limit_fn(limits: SandboxLimits) -> Any:
        def apply() -> None:  # pragma: no cover - 仅在子进程启动时执行
            try:
                import resource

                memory = _to_bytes_mib(limits.memory_mib)
                soft, hard = resource.getrlimit(resource.RLIMIT_AS)
                resource.setrlimit(
                    resource.RLIMIT_AS, (min(memory, hard) if hard > 0 else memory, hard)
                )
                soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
                value = min(limits.max_open_files, hard) if hard > 0 else limits.max_open_files
                resource.setrlimit(resource.RLIMIT_NOFILE, (value, value))
                soft, hard = resource.getrlimit(resource.RLIMIT_NPROC)
                value = min(limits.max_threads, hard) if hard > 0 else limits.max_threads
                resource.setrlimit(resource.RLIMIT_NPROC, (value, value))
            except (ImportError, OSError, ValueError):
                pass

        return apply

    async def start(self, container_id: str) -> None:
        process = self._processes.get(container_id)
        if process is None:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动进程不存在",
                details={"instanceId": container_id},
            )

    async def stop(self, container_id: str, *, timeout_s: float = 10.0) -> None:
        process = self._processes.get(container_id)
        if process is None or process.returncode is not None:
            return
        process.terminate()
        try:
            await asyncio.wait_for(process.wait(), timeout_s)
        except TimeoutError:
            process.kill()
            await process.wait()

    async def remove(self, container_id: str) -> None:
        await self.stop(container_id)
        self._processes.pop(container_id, None)

    async def inspect(self, container_id: str) -> RuntimeStatus:
        process = self._processes.get(container_id)
        if process is None:
            return RuntimeStatus(running=False, exit_code=None)
        return RuntimeStatus(
            running=process.returncode is None,
            exit_code=process.returncode,
        )

    async def wait_exit(self, container_id: str) -> int | None:
        waiter = self._exit_waiters.get(container_id)
        if waiter is None:
            process = self._processes.get(container_id)
            if process is None:
                return None
            return await process.wait()
        return await waiter

    async def stats(self, container_id: str) -> dict[str, Any]:
        process = self._processes.get(container_id)
        if process is None:
            return {}
        pid = process.pid
        memory_mb = 0.0
        try:
            status = Path(f"/proc/{pid}/status").read_text(encoding="utf-8")
            for line in status.splitlines():
                if line.startswith("VmRSS:"):
                    memory_mb = int(line.split()[1]) / 1024.0
                    break
        except (FileNotFoundError, OSError, ValueError):
            pass
        cpu_seconds = 0.0
        try:
            stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8").split()
            cpu_seconds = (int(stat[13]) + int(stat[14])) / os.sysconf("SC_CLK_TCK")
        except (FileNotFoundError, OSError, ValueError, IndexError):
            pass
        now = time.monotonic()
        previous = self._cpu_prev.get(container_id)
        cpu_percent = 0.0
        if previous is not None and now > previous[0]:
            cpu_percent = max((cpu_seconds - previous[1]) / (now - previous[0]) * 100.0, 0.0)
        self._cpu_prev[container_id] = (now, cpu_seconds)
        return {
            "cpuPercent": round(cpu_percent, 3),
            "memoryMb": round(memory_mb, 3),
            "pids": 1,
        }

    async def logs(self, container_id: str, *, tail: int = 200) -> str:
        path = self._logs.get(container_id)
        if path is None or not path.exists():
            return ""
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        return "\n".join(lines[-tail:])

    async def close(self) -> None:
        for instance_id in list(self._processes):
            await self.remove(instance_id)


def build_backend(
    *,
    kind: str,
    docker_socket: str,
    process_root: str,
    registry_username: str,
    registry_password: str,
    timeout_s: float,
) -> ContainerBackend:
    if kind == "docker":
        return DockerBackend(
            docker_socket,
            timeout_s=timeout_s,
            registry_username=registry_username,
            registry_password=registry_password,
        )
    if kind == "process":
        return ProcessBackend(process_root=process_root)
    raise AppError(
        ErrorCode.DRV_LOAD_FAILED,
        "未知的驱动运行时后端",
        details={"backend": kind},
    )
