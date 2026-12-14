"""版本化驱动 IPC：长度前缀 JSON 帧，支持 Unix socket（默认）与 TCP。

核心与厂商 SDK 只通过该协议交互，不链接厂商二进制（《05》§1.3 / FR-21）。
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import struct
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode

logger = logging.getLogger("iov.driver.ipc")

FRAME_HEADER = struct.Struct("!I")
MAX_FRAME_BYTES = 4 * 1024 * 1024
SUPPORTED_MAJOR = 1


class IpcProtocolError(AppError):
    def __init__(self, message: str, *, details: dict[str, Any] | None = None) -> None:
        super().__init__(ErrorCode.DRV_LOAD_FAILED, message, details=details)


def protocol_major(version: str) -> int:
    try:
        return int(str(version).split(".", 1)[0])
    except (TypeError, ValueError) as exc:
        raise IpcProtocolError("非法 IPC 协议版本", details={"version": version}) from exc


def negotiate_ipc_version(driver_version: str, core_version: str = "1.0") -> str:
    if (
        protocol_major(driver_version) != protocol_major(core_version)
        or protocol_major(driver_version) != SUPPORTED_MAJOR
    ):
        raise IpcProtocolError(
            "驱动 IPC 协议版本不兼容",
            details={"driver": driver_version, "core": core_version},
        )
    return core_version


async def write_frame(writer: asyncio.StreamWriter, payload: dict[str, Any]) -> None:
    body = json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    if len(body) > MAX_FRAME_BYTES:
        raise IpcProtocolError("IPC 帧超过上限", details={"size": len(body)})
    writer.write(FRAME_HEADER.pack(len(body)) + body)
    await writer.drain()


async def read_frame(reader: asyncio.StreamReader) -> dict[str, Any] | None:
    try:
        header = await reader.readexactly(FRAME_HEADER.size)
    except asyncio.IncompleteReadError:
        return None
    (size,) = FRAME_HEADER.unpack(header)
    if size <= 0 or size > MAX_FRAME_BYTES:
        raise IpcProtocolError("IPC 帧长度非法", details={"size": size})
    try:
        body = await reader.readexactly(size)
    except asyncio.IncompleteReadError:
        return None
    try:
        payload = json.loads(body)
    except json.JSONDecodeError as exc:
        raise IpcProtocolError("IPC 帧不是合法 JSON") from exc
    if not isinstance(payload, dict):
        raise IpcProtocolError("IPC 帧必须是对象")
    return payload


@dataclass
class DriverHello:
    protocol_version: str
    driver_id: str
    instance_id: str
    capabilities: list[str]


EventHandler = Callable[[dict[str, Any]], Awaitable[None] | None]


class DriverIpcServer:
    """核心侧 IPC 服务端：等待驱动连接、版本协商，并作为 RPC 客户端调用驱动。"""

    def __init__(
        self,
        socket_path: str,
        *,
        expected_version: str = "1.0",
        on_event: EventHandler | None = None,
        socket_mode: int = 0o600,
    ) -> None:
        self.socket_path = socket_path
        self.expected_version = expected_version
        self.on_event = on_event
        self.socket_mode = socket_mode
        self._server: asyncio.AbstractServer | None = None
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._hello: asyncio.Future[DriverHello] | None = None
        self._connected = asyncio.Event()
        self._disconnected = asyncio.Event()
        self._closing = False
        self._pending: dict[str, asyncio.Future[Any]] = {}
        self._read_task: asyncio.Task[Any] | None = None

    async def start(self) -> None:
        path = Path(self.socket_path)
        await asyncio.to_thread(path.parent.mkdir, parents=True, exist_ok=True)
        if await asyncio.to_thread(path.exists):
            await asyncio.to_thread(path.unlink)
        self._hello = asyncio.get_running_loop().create_future()
        self._server = await asyncio.start_unix_server(self._handle, path=str(path))
        os.chmod(path, self.socket_mode)

    async def wait_hello(self, timeout_s: float) -> DriverHello:
        if self._hello is None:
            raise IpcProtocolError("IPC 服务端未启动")
        try:
            return await asyncio.wait_for(asyncio.shield(self._hello), timeout_s)
        except TimeoutError as exc:
            raise IpcProtocolError("等待驱动 IPC 握手超时", details={"socket": self.socket_path}) from exc

    async def _handle(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if self._writer is not None:
            writer.close()
            await writer.wait_closed()
            return
        self._reader = reader
        self._writer = writer
        try:
            hello = await read_frame(reader)
            if hello is None or hello.get("type") != "hello":
                raise IpcProtocolError("驱动首帧必须为 hello")
            version = str(hello.get("protocolVersion", ""))
            negotiate_ipc_version(version, self.expected_version)
            info = DriverHello(
                protocol_version=version,
                driver_id=str(hello.get("driverId", "")),
                instance_id=str(hello.get("instanceId", "")),
                capabilities=[str(item) for item in (hello.get("capabilities") or [])],
            )
            await write_frame(
                writer,
                {
                    "type": "hello_ack",
                    "protocolVersion": self.expected_version,
                    "role": "core",
                },
            )
            self._connected.set()
            if self._hello is not None and not self._hello.done():
                self._hello.set_result(info)
            self._read_task = asyncio.create_task(self._read_loop(reader))
            await self._read_task
        except (IpcProtocolError, asyncio.IncompleteReadError, ConnectionError) as exc:
            if not self._closing:
                logger.warning("驱动 IPC 连接异常 socket=%s error=%s", self.socket_path, exc)
            if self._hello is not None and not self._hello.done():
                self._hello.set_exception(exc)
        finally:
            self._connected.clear()
            self._disconnected.set()
            self._fail_pending(IpcProtocolError("驱动 IPC 连接已断开"))
            if self._writer is not None:
                self._writer.close()
                try:
                    await self._writer.wait_closed()
                except (ConnectionError, OSError):
                    pass
            self._writer = None
            self._reader = None

    async def _read_loop(self, reader: asyncio.StreamReader) -> None:
        while True:
            message = await read_frame(reader)
            if message is None:
                return
            message_type = message.get("type")
            if message_type == "response":
                request_id = str(message.get("id", ""))
                future = self._pending.pop(request_id, None)
                if future is not None and not future.done():
                    if message.get("ok", True):
                        future.set_result(message.get("result"))
                    else:
                        error = message.get("error") or {}
                        future.set_exception(
                            AppError(
                                error.get("code") or ErrorCode.DRV_LOAD_FAILED,
                                error.get("message") or "驱动调用失败",
                                details=error.get("details") or {},
                            )
                        )
            elif message_type == "event" and self.on_event is not None:
                result = self.on_event(message)
                if asyncio.iscoroutine(result):
                    await result
            elif message_type == "ping":
                await write_frame(
                    self._writer,  # type: ignore[arg-type]
                    {"type": "pong", "ts": message.get("ts")},
                )

    async def call(self, method: str, params: dict[str, Any] | None = None, *, timeout_s: float = 5.0) -> Any:
        if self._writer is None or not self._connected.is_set():
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动 IPC 未连接",
                details={"socket": self.socket_path},
            )
        request_id = uuid.uuid4().hex
        future: asyncio.Future[Any] = asyncio.get_running_loop().create_future()
        self._pending[request_id] = future
        try:
            await write_frame(
                self._writer,
                {
                    "type": "request",
                    "id": request_id,
                    "method": method,
                    "params": params or {},
                },
            )
            return await asyncio.wait_for(future, timeout_s)
        except TimeoutError as exc:
            raise AppError(
                ErrorCode.DRV_LOAD_FAILED,
                "驱动 IPC 调用超时",
                details={"method": method, "timeout_s": timeout_s},
            ) from exc
        finally:
            self._pending.pop(request_id, None)

    async def send_event(self, event: str, data: dict[str, Any]) -> None:
        if self._writer is None:
            raise AppError(ErrorCode.DRV_LOAD_FAILED, "驱动 IPC 未连接")
        await write_frame(self._writer, {"type": "event", "event": event, "data": data})

    def _fail_pending(self, exc: BaseException) -> None:
        for future in self._pending.values():
            if not future.done():
                future.set_exception(exc)
        self._pending.clear()

    async def wait_disconnected(self, timeout_s: float | None = None) -> bool:
        try:
            await asyncio.wait_for(self._disconnected.wait(), timeout_s)
            return True
        except TimeoutError:
            return False

    async def close(self) -> None:
        self._closing = True
        self._fail_pending(IpcProtocolError("驱动 IPC 服务端关闭"))
        if self._read_task is not None:
            self._read_task.cancel()
            try:
                await self._read_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._read_task = None
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except (ConnectionError, OSError):
                pass
            self._writer = None
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None
        path = Path(self.socket_path)
        if await asyncio.to_thread(path.exists):
            try:
                await asyncio.to_thread(path.unlink)
            except OSError:
                pass


class DriverIpcClient:
    """驱动侧 IPC 客户端（真实驱动与测试夹具共用）。"""

    def __init__(self, socket_path: str, *, protocol_version: str = "1.0") -> None:
        self.socket_path = socket_path
        self.protocol_version = protocol_version
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None

    async def connect(self, *, driver_id: str, instance_id: str, capabilities: list[str] | None = None) -> None:
        self._reader, self._writer = await asyncio.open_unix_connection(self.socket_path)
        await write_frame(
            self._writer,
            {
                "type": "hello",
                "protocolVersion": self.protocol_version,
                "role": "driver",
                "driverId": driver_id,
                "instanceId": instance_id,
                "capabilities": capabilities or [],
            },
        )
        ack = await read_frame(self._reader)
        if ack is None or ack.get("type") != "hello_ack":
            raise IpcProtocolError("驱动未收到 hello_ack")
        negotiate_ipc_version(str(ack.get("protocolVersion", "")), self.protocol_version)

    async def serve(self, handler: Callable[[str, dict[str, Any]], Awaitable[Any]]) -> None:
        if self._reader is None or self._writer is None:
            raise IpcProtocolError("IPC 尚未连接")
        while True:
            message = await read_frame(self._reader)
            if message is None:
                return
            if message.get("type") == "request":
                request_id = str(message.get("id", ""))
                method = str(message.get("method", ""))
                params = message.get("params") or {}
                try:
                    result = await handler(method, params)
                    response = {"type": "response", "id": request_id, "ok": True, "result": result}
                except AppError as exc:
                    response = {
                        "type": "response",
                        "id": request_id,
                        "ok": False,
                        "error": {"code": exc.code, "message": exc.message, "details": exc.details},
                    }
                except Exception as exc:  # noqa: BLE001 - 驱动必须返回结构化错误
                    response = {
                        "type": "response",
                        "id": request_id,
                        "ok": False,
                        "error": {"code": ErrorCode.DRV_LOAD_FAILED.value, "message": str(exc)},
                    }
                await write_frame(self._writer, response)
            elif message.get("type") == "event":
                logger.info("驱动事件 event=%s", message.get("event"))

    async def send_event(self, event: str, data: dict[str, Any]) -> None:
        if self._writer is None:
            raise IpcProtocolError("IPC 尚未连接")
        await write_frame(self._writer, {"type": "event", "event": event, "data": data})

    async def close(self) -> None:
        if self._writer is not None:
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except (ConnectionError, OSError):
                pass
            self._writer = None
        self._reader = None
