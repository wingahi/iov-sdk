"""E2E 驱动夹具：实现版本化 IPC 的最小驱动，用于无 Docker 环境的运行时验证。

支持方法：info/init/health/collect/write/subscribe/on_config/dispose；
``crash`` 主动退出用于验证自动拉起与熔断，``hang`` 模拟健康检查超时，
``emit`` 在已订阅设备上主动推送 ``event`` 帧用于验证核心侧事件分发。
"""

from __future__ import annotations

import asyncio
import os
import sys

from iov_sdk.modules.sandbox.ipc import DriverIpcClient


class EchoDriver:
    def __init__(self, client: DriverIpcClient | None = None) -> None:
        self.client = client
        self.config: dict = {}
        self.devices: dict[str, dict] = {}
        self.subscriptions: dict[str, list[str]] = {}
        self.disposed = False

    async def handle(self, method: str, params: dict) -> object:
        if method == "info":
            return {
                "driverId": os.environ.get("IOV_DRIVER_ID", "echo"),
                "protocol": "mock",
                "version": os.environ.get("IOV_DRIVER_VERSION", "1.0.0"),
                "capabilities": ["collect", "write", "subscribe"],
            }
        if method == "init":
            if params.get("config", {}).get("failInit"):
                raise RuntimeError("init rejected by config")
            self.config = params.get("config") or {}
            return {"ok": True}
        if method == "health":
            if self.disposed:
                raise RuntimeError("driver disposed")
            return {
                "state": "RUNNING",
                "devices": len(self.devices),
                "configVersion": self.config.get("version", "0"),
            }
        if method == "connect":
            device_id = str(params.get("deviceId", ""))
            self.devices[device_id] = {"connected": True}
            return {"deviceId": device_id}
        if method == "disconnect":
            self.devices.pop(str(params.get("deviceId", "")), None)
            return {"ok": True}
        if method == "collect":
            device_id = str(params.get("deviceId", ""))
            return [
                {"deviceId": device_id, "key": "temperature", "value": 26.5, "ts": 0},
                {"deviceId": device_id, "key": "humidity", "value": 51.0, "ts": 0},
            ]
        if method == "write":
            return {"ok": True, "deviceId": params.get("deviceId"), "service": params.get("service")}
        if method == "subscribe":
            device_id = str(params.get("deviceId", ""))
            self.subscriptions[device_id] = [
                str(item) for item in (params.get("eventTypes") or [])
            ]
            # 订阅成功后主动推送一帧 event，用于验证核心侧按 deviceId 分发。
            if self.client is not None and device_id:
                await self.client.send_event(
                    "telemetry",
                    {
                        "deviceId": device_id,
                        "eventKey": "driver.subscribed",
                        "level": "info",
                        "payload": {"temperature": 31.5, "humidity": 42},
                    },
                )
            return {
                "ok": True,
                "deviceId": device_id,
                "eventTypes": self.subscriptions[device_id],
            }
        if method == "on_config":
            self.config = params or {}
            return {"ok": True, "config": self.config}
        if method == "dispose":
            self.disposed = True
            asyncio.get_running_loop().call_later(0.1, os._exit, 0)
            return {"ok": True}
        if method == "crash":
            asyncio.get_running_loop().call_later(0.1, os._exit, 17)
            return {"ok": True, "crash": True}
        if method == "hang":
            await asyncio.sleep(3600)
            return {"ok": True}
        if method == "oom":
            chunks = []
            for _ in range(1024):
                chunks.append(bytearray(1024 * 1024))
            return {"allocated": len(chunks)}
        raise ValueError(f"unknown method {method}")


async def main() -> None:
    socket_path = os.environ["IOV_DRIVER_IPC_SOCKET"]
    driver = EchoDriver()
    for attempt in range(50):
        try:
            client = DriverIpcClient(
                socket_path, protocol_version=os.environ.get("IOV_DRIVER_PROTOCOL_VERSION", "1.0")
            )
            await client.connect(
                driver_id=os.environ.get("IOV_DRIVER_ID", "echo"),
                instance_id=os.environ.get("IOV_DRIVER_INSTANCE_ID", ""),
                capabilities=["collect", "write", "subscribe"],
            )
            driver.client = client
            print(f"echo-driver connected socket={socket_path}", flush=True)
            await client.serve(driver.handle)
            return
        except (FileNotFoundError, ConnectionRefusedError, OSError):
            await asyncio.sleep(0.1)
    raise SystemExit(f"cannot connect to IPC socket {socket_path}")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
