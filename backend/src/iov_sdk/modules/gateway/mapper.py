"""设备/点位映射：协议原始地址 → 标准模型属性。

映射只在网关内部执行轻量类型转换、量纲缩放与枚举翻译；完整语义映射仍由
``mapping-engine`` 在 stream-normalizer 中完成（《05》§1.5、§1.8）。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Iterable

from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.gateway.base import Protocol

_DATA_TYPES = frozenset({"float", "double", "int", "int32", "int64", "bool", "boolean", "string", "enum"})
_DEFAULT_REGISTER_COUNTS = {"float": 2, "int32": 2, "double": 4, "int64": 4}


def _get(record: dict[str, Any], *names: str, default: Any = None) -> Any:
    for name in names:
        if name in record and record[name] is not None:
            return record[name]
    return default


@dataclass(frozen=True)
class PointSpec:
    source: str
    target: str
    data_type: str = "float"
    scale: float = 1.0
    offset: float = 0.0
    unit: str | None = None
    enum_map: dict[str, str] = field(default_factory=dict)
    writable: bool = False
    metadata: dict[str, Any] = field(default_factory=dict)

    @classmethod
    def from_record(cls, record: dict[str, Any]) -> "PointSpec":
        data_type = str(_get(record, "data_type", "dataType", default="float")).strip().lower()
        enum_raw = _get(record, "enum_map", "enumMap", default={}) or {}
        if not isinstance(enum_raw, dict):
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "枚举映射必须是对象",
                details={"source": _get(record, "source", default="")},
            )
        metadata = _get(record, "metadata", default={}) or {}
        spec = cls(
            source=str(_get(record, "source", default="")).strip(),
            target=str(_get(record, "target", default="")).strip(),
            data_type=data_type,
            scale=float(_get(record, "scale", default=1.0) or 1.0),
            offset=float(_get(record, "offset", default=0.0) or 0.0),
            unit=_get(record, "unit"),
            enum_map={str(key): str(value) for key, value in enum_raw.items()},
            writable=bool(_get(record, "writable", default=False)),
            metadata=metadata if isinstance(metadata, dict) else {},
        )
        spec.validate()
        return spec

    def validate(self) -> None:
        if not self.source or not self.target:
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位 source/target 不能为空",
                details={"source": self.source, "target": self.target},
            )
        if self.data_type not in _DATA_TYPES:
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位数据类型不支持",
                details={"source": self.source, "dataType": self.data_type, "supported": sorted(_DATA_TYPES)},
            )
        if self.scale == 0:
            raise AppError(
                ErrorCode.GW_POINT_INVALID,
                "点位缩放系数不能为 0",
                details={"source": self.source},
            )

    @property
    def register_type(self) -> str:
        return str(self.metadata.get("registerType") or self.metadata.get("register_type") or "holding")

    @property
    def register_count(self) -> int:
        raw = self.metadata.get("count")
        if raw is not None:
            try:
                return max(1, int(raw))
            except (TypeError, ValueError):
                return 1
        # 未显式声明时按数据类型推断寄存器宽度（float/int32=2，double/int64=4）。
        return _DEFAULT_REGISTER_COUNTS.get(self.data_type, 1)


def _path_get(payload: Any, path: str) -> Any:
    """按点分路径取值；支持数组下标 ``a.b[0]``。"""
    current = payload
    for raw in path.split("."):
        if not raw:
            continue
        name, _, index_part = raw.partition("[")
        if name:
            if not isinstance(current, dict) or name not in current:
                return _MISSING
            current = current[name]
        if index_part:
            index_text = index_part.rstrip("]")
            if not isinstance(current, list):
                return _MISSING
            try:
                current = current[int(index_text)]
            except (ValueError, IndexError):
                return _MISSING
    return current


_MISSING = object()


def _normalize_modbus_address(value: Any) -> str:
    text = str(value).strip()
    return text


def _cast(spec: PointSpec, value: Any) -> Any:
    if spec.enum_map:
        mapped = spec.enum_map.get(str(value))
        if mapped is not None:
            return mapped
    if spec.data_type in ("bool", "boolean"):
        if isinstance(value, bool):
            return value
        return str(value).strip().lower() in ("1", "true", "on", "yes", "y")
    if spec.data_type in ("int", "int32", "int64"):
        try:
            number = float(value)
            number = number * spec.scale + spec.offset
            return int(round(number))
        except (TypeError, ValueError):
            return value
    if spec.data_type in ("float", "double"):
        try:
            return float(value) * spec.scale + spec.offset
        except (TypeError, ValueError):
            return value
    if spec.data_type == "enum":
        return spec.enum_map.get(str(value), value)
    return str(value)


def _uncast(spec: PointSpec, value: Any) -> Any:
    if spec.enum_map:
        for key, label in spec.enum_map.items():
            if str(label) == str(value):
                value = key
                break
    if spec.data_type in ("bool", "boolean"):
        if isinstance(value, bool):
            return 1 if value else 0
        return 1 if str(value).strip().lower() in ("1", "true", "on", "yes", "y") else 0
    if spec.data_type in ("int", "int32", "int64"):
        try:
            return int(round((float(value) - spec.offset) / spec.scale))
        except (TypeError, ValueError):
            return value
    if spec.data_type in ("float", "double"):
        try:
            return (float(value) - spec.offset) / spec.scale
        except (TypeError, ValueError):
            return value
    return value


class PointMapper:
    """点位映射集合；编解码均保持无副作用。"""

    def __init__(self, points: Iterable[PointSpec] = ()) -> None:
        self._points = list(points)

    @classmethod
    def from_records(cls, records: Iterable[dict[str, Any]]) -> "PointMapper":
        return cls(PointSpec.from_record(record) for record in records)

    def __len__(self) -> int:
        return len(self._points)

    @property
    def points(self) -> list[PointSpec]:
        return list(self._points)

    def modbus_points(self, register_type: str | None = None) -> list[PointSpec]:
        return [
            point
            for point in self._points
            if register_type is None or point.register_type == register_type
        ]

    def decode(self, payload: Any, protocol: Protocol) -> dict[str, Any]:
        values: dict[str, Any] = {}
        if protocol == Protocol.MODBUS:
            registers = self._extract_modbus(payload)
            for point in self._points:
                raw = registers.get(_normalize_modbus_address(point.source), _MISSING)
                if raw is not _MISSING:
                    values[point.target] = _cast(point, raw)
            return values
        if protocol == Protocol.OPC_UA:
            nodes = payload.get("nodes") if isinstance(payload, dict) and "nodes" in payload else payload
            for point in self._points:
                raw = nodes.get(point.source, _MISSING) if isinstance(nodes, dict) else _MISSING
                if raw is not _MISSING:
                    values[point.target] = _cast(point, raw)
            return values
        for point in self._points:
            raw = _path_get(payload, point.source)
            if raw is not _MISSING:
                values[point.target] = _cast(point, raw)
        return values

    def encode(self, values: dict[str, Any], protocol: Protocol) -> dict[str, Any]:
        mapped: dict[str, Any] = {}
        for point in self._points:
            if point.target not in values:
                continue
            mapped[point.source] = _uncast(point, values[point.target])
        if protocol == Protocol.MODBUS:
            return {"registers": mapped, "function": 6}
        if protocol == Protocol.OPC_UA:
            return {"nodes": mapped}
        return mapped

    @staticmethod
    def _extract_modbus(payload: Any) -> dict[str, Any]:
        if not isinstance(payload, dict):
            return {}
        registers = payload.get("registers", payload)
        if isinstance(registers, dict):
            return {_normalize_modbus_address(key): value for key, value in registers.items()}
        if isinstance(registers, list):
            start = int(payload.get("startAddress", 0) or 0)
            return {_normalize_modbus_address(start + index): value for index, value in enumerate(registers)}
        return {}
