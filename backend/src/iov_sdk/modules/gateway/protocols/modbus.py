"""Modbus TCP 网关：轮询读取寄存器、按点位映射上行，并支持下写寄存器。"""

from __future__ import annotations

import asyncio
import logging
import struct
from datetime import UTC, datetime
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import (
    ConnectionState,
    DownlinkCommand,
    GatewayConfig,
    Protocol,
    ProtocolGateway,
    UplinkMessage,
    bytes_to_frame,
)

_FUNCTIONS = {"coil": 1, "discrete": 2, "holding": 3, "input": 4}


def _adu(transaction_id: int, unit_id: int, pdu: bytes) -> bytes:
    payload = struct.pack(">B", unit_id) + pdu
    return struct.pack(">HHH", transaction_id & 0xFFFF, 0, len(payload)) + payload


def build_read_request(register_type: str, transaction_id: int, unit_id: int, address: int, count: int) -> bytes:
    function = _FUNCTIONS.get(register_type)
    if function is None:
        raise AppError(
            ErrorCode.GW_CONFIG_INVALID,
            "Modbus 寄存器类型不支持",
            details={"registerType": register_type, "supported": sorted(_FUNCTIONS)},
        )
    return _adu(transaction_id, unit_id, struct.pack(">BHH", function, address, count))


def build_write_single_register(transaction_id: int, unit_id: int, address: int, value: int) -> bytes:
    return _adu(transaction_id, unit_id, struct.pack(">BHH", 6, address, value & 0xFFFF))


def build_write_multiple_registers(
    transaction_id: int, unit_id: int, address: int, values: list[int]
) -> bytes:
    body = struct.pack(">BHHB", 16, address, len(values), len(values) * 2)
    body += b"".join(struct.pack(">H", value & 0xFFFF) for value in values)
    return _adu(transaction_id, unit_id, body)


def parse_response(data: bytes) -> dict[str, Any]:
    if len(data) < 9:
        raise AppError(ErrorCode.GW_DECODE_FAILED, "Modbus 响应长度不足", details={"length": len(data)})
    transaction_id, protocol_id, length = struct.unpack(">HHH", data[:6])
    if protocol_id != 0:
        raise AppError(ErrorCode.GW_DECODE_FAILED, "Modbus 协议标识非 0", details={"protocolId": protocol_id})
    unit_id = data[6]
    function = data[7]
    if function & 0x80:
        exception_code = data[8]
        raise AppError(
            ErrorCode.GW_DECODE_FAILED,
            "Modbus 设备返回异常",
            details={"exceptionCode": exception_code, "function": function & 0x7F},
        )
    result: dict[str, Any] = {
        "transactionId": transaction_id,
        "unitId": unit_id,
        "function": function,
    }
    if function in (3, 4):
        byte_count = data[8]
        count = byte_count // 2
        result["registers"] = list(struct.unpack(f">{count}H", data[9 : 9 + byte_count]))
    elif function in (1, 2):
        byte_count = data[8]
        bits: list[int] = []
        for byte in data[9 : 9 + byte_count]:
            bits.extend((byte >> bit) & 1 for bit in range(8))
        result["bits"] = bits
    elif function == 6:
        address, value = struct.unpack(">HH", data[8:12])
        result.update({"address": address, "value": value})
    elif function == 16:
        address, count = struct.unpack(">HH", data[8:12])
        result.update({"address": address, "count": count})
    else:
        result["raw"] = data[8:].hex()
    return result


def register_offset(source: Any, register_type: str) -> int:
    text = str(source).strip()
    if ":" in text:
        prefix, _, rest = text.partition(":")
        register_type = prefix.strip().lower()
        text = rest.strip()
    value = int(text, 16) if text.lower().startswith("0x") else int(text)
    if register_type == "holding" and value >= 40001:
        return value - 40001
    if register_type == "input" and value >= 30001:
        return value - 30001
    if register_type == "discrete" and value >= 10001:
        return value - 10001
    if register_type == "coil" and value >= 1 and value < 10000 and str(source).strip().isdigit():
        return value - 1
    return value


def combine_registers(registers: list[int], data_type: str, word_order: str = "big") -> Any:
    if data_type in ("float", "double"):
        if len(registers) == 2:
            words = registers if word_order == "big" else list(reversed(registers))
            return struct.unpack(">f", struct.pack(">HH", words[0], words[1]))[0]
        if len(registers) == 4:
            words = registers if word_order == "big" else list(reversed(registers))
            return struct.unpack(">d", struct.pack(">HHHH", *words))[0]
    if data_type in ("int32", "int") and len(registers) == 2:
        words = registers if word_order == "big" else list(reversed(registers))
        value = (words[0] << 16) | words[1]
        return value - 0x100000000 if value >= 0x80000000 else value
    if data_type == "int64" and len(registers) == 4:
        words = registers if word_order == "big" else list(reversed(registers))
        value = 0
        for word in words:
            value = (value << 16) | word
        return value - 0x10000000000000000 if value >= 0x8000000000000000 else value
    if not registers:
        return None
    return registers[0]


def _parse_dt(value: Any) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None


class ModbusGateway(ProtocolGateway):
    protocol = Protocol.MODBUS

    def __init__(self, config: GatewayConfig, mapper: Any, on_uplink: Any, logger: logging.Logger | None = None) -> None:
        super().__init__(config, mapper, on_uplink, logger)
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._poll_task: asyncio.Task[Any] | None = None
        self._transaction = 0
        self._unit_id = int(config.get("unitId") or config.get("unit_id") or 1)
        self._device_key = str(config.get("deviceKey") or config.get("device_key") or config.name)

    # ------------------------------------------------------------- lifecycle
    async def _start(self) -> None:
        await self._connect()
        self._poll_task = asyncio.create_task(self._poll_loop(), name=f"modbus-{self.config.gateway_id}")

    async def _stop(self) -> None:
        if self._poll_task is not None:
            self._poll_task.cancel()
            try:
                await self._poll_task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._poll_task = None
        await self._close()

    async def _connect(self) -> None:
        try:
            self._reader, self._writer = await asyncio.wait_for(
                asyncio.open_connection(self.config.host, self.config.port or 502),
                timeout=self.config.timeout_s,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            raise AppError(
                ErrorCode.GW_CONNECTION_FAILED,
                "Modbus 设备连接失败",
                details={"host": self.config.host, "port": self.config.port or 502, "reason": str(exc)},
            ) from exc

    async def _close(self) -> None:
        if self._writer is not None:
            try:
                self._writer.close()
                await self._writer.wait_closed()
            except Exception:  # noqa: BLE001
                pass
        self._reader = None
        self._writer = None

    def _next_transaction(self) -> int:
        self._transaction = (self._transaction + 1) & 0xFFFF
        return self._transaction

    async def _request(self, request: bytes) -> dict[str, Any]:
        if self._reader is None or self._writer is None:
            raise AppError(ErrorCode.GW_NOT_RUNNING, "Modbus 连接未建立")
        self._writer.write(request)
        await self._writer.drain()
        header = await asyncio.wait_for(self._reader.readexactly(6), timeout=self.config.timeout_s)
        _, _, length = struct.unpack(">HHH", header)
        body = await asyncio.wait_for(self._reader.readexactly(length), timeout=self.config.timeout_s)
        return parse_response(header + body)

    async def _poll_loop(self) -> None:
        while True:
            try:
                if self._writer is None:
                    await self._connect()
                    self._state = ConnectionState.CONNECTED
                points = self.mapper.modbus_points()
                payload_registers: dict[str, Any] = {}
                if points:
                    for register_type in ("holding", "input", "coil", "discrete"):
                        group = [point for point in points if point.register_type == register_type]
                        payload_registers.update(await self._read_points(group))
                if payload_registers:
                    await self._emit(
                        UplinkMessage(
                            payload={"registers": payload_registers},
                            device_key=self._device_key,
                            event_type="telemetry",
                            event_key="modbus.telemetry",
                            raw_code="MODBUS",
                        )
                    )
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # noqa: BLE001 - 轮询异常下一周期重连
                self._last_error = str(exc)
                self._stats["errors"] += 1
                self._logger.warning("Modbus 轮询异常 gateway=%s: %s", self.config.gateway_id, exc)
                await self._close()
            await asyncio.sleep(self.config.poll_interval_s)

    async def _read_points(self, points: list[Any]) -> dict[str, Any]:
        if not points:
            return {}
        offsets = []
        for point in points:
            offset = register_offset(point.source, point.register_type)
            offsets.append((offset, point))
        offsets.sort(key=lambda item: item[0])
        result: dict[str, Any] = {}
        index = 0
        while index < len(offsets):
            start, _ = offsets[index]
            end = start + offsets[index][1].register_count
            group = [offsets[index]]
            cursor = index + 1
            while cursor < len(offsets) and offsets[cursor][0] <= end:
                group.append(offsets[cursor])
                end = max(end, offsets[cursor][0] + offsets[cursor][1].register_count)
                cursor += 1
            count = end - start
            register_type = group[0][1].register_type
            max_count = 125 if register_type in ("holding", "input") else 2000
            if count > max_count:
                # 超出单帧读取上限时退化为逐点读取，避免设备返回非法长度。
                for offset, point in group:
                    result.update(await self._read_single(register_type, offset, point))
                index = cursor
                continue
            data = await self._request(
                build_read_request(
                    register_type,
                    self._next_transaction(),
                    self._unit_id,
                    start,
                    count,
                )
            )
            registers = data.get("registers") or data.get("bits") or []
            for offset, point in group:
                begin = offset - start
                raw_values = registers[begin : begin + point.register_count]
                result[point.source] = self._combine(point, raw_values)
            index = cursor
        return result

    async def _read_single(self, register_type: str, offset: int, point: Any) -> dict[str, Any]:
        data = await self._request(
            build_read_request(
                register_type,
                self._next_transaction(),
                self._unit_id,
                offset,
                point.register_count,
            )
        )
        registers = data.get("registers") or data.get("bits") or []
        return {point.source: self._combine(point, registers[: point.register_count])}

    @staticmethod
    def _combine(point: Any, raw_values: list[Any]) -> Any:
        if point.data_type in ("float", "double", "int32", "int64", "int") and len(raw_values) > 1:
            word_order = str(point.metadata.get("wordOrder") or "big")
            return combine_registers(raw_values, point.data_type, word_order)
        return raw_values[0] if raw_values else None
        return result

    # --------------------------------------------------------------- codec
    async def decode_uplink(self, frame: Any) -> UplinkMessage:
        if not isinstance(frame, dict):
            raise AppError(ErrorCode.GW_DECODE_FAILED, "Modbus 上行帧必须是对象")
        payload = frame.get("payload") if isinstance(frame.get("payload"), dict) else frame
        registers = payload.get("registers", payload)
        if not isinstance(registers, dict):
            registers = {}
        return UplinkMessage(
            payload={"registers": registers},
            device_key=frame.get("deviceKey") or frame.get("device_key") or self._device_key,
            event_type=str(frame.get("eventType") or "telemetry"),
            event_key=str(frame.get("eventKey") or "modbus.telemetry"),
            level=str(frame.get("level") or "info"),
            device_ts=_parse_dt(frame.get("deviceTs")),
            raw_code=str(frame.get("rawCode") or "MODBUS"),
        )

    async def encode_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        params = dict(command.params or {})
        register_type = str(params.get("registerType") or "holding")
        if "registers" in params and isinstance(params["registers"], dict):
            pairs = list(params["registers"].items())
            if not pairs:
                raise AppError(ErrorCode.GW_ENCODE_FAILED, "Modbus 下行缺少寄存器参数")
            address = register_offset(pairs[0][0], register_type)
            values = [int(value) & 0xFFFF for _, value in pairs]
        else:
            address = register_offset(params.get("address", 0), register_type)
            if "values" in params:
                values = [int(value) & 0xFFFF for value in params["values"]]
            else:
                values = [int(params.get("value", 0)) & 0xFFFF]
        if len(values) == 1:
            frame = build_write_single_register(self._next_transaction(), self._unit_id, address, values[0])
            function = 6
        else:
            frame = build_write_multiple_registers(
                self._next_transaction(), self._unit_id, address, values
            )
            function = 16
        return {
            "function": function,
            "address": address,
            "values": values,
            "frame": bytes_to_frame(frame),
        }

    async def send_downlink(self, command: DownlinkCommand) -> dict[str, Any]:
        encoded = await self.encode_downlink(command)
        import base64

        sent = False
        if self._writer is not None and self._state.value == "CONNECTED":
            self._writer.write(base64.b64decode(encoded["frame"]["data"]))
            await self._writer.drain()
            sent = True
        self._stats["downlink"] += 1
        return {"encoded": encoded, "sent": sent}
