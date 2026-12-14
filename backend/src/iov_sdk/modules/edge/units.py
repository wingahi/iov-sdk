"""边缘本地归一的单位换算（《02》FR-37）。

只覆盖常用量纲的确定性换算；未知单位不做猜测，保留原值并记录单位元数据。
目标单位来自映射规则或物模型属性，源单位由边缘代理从设备点表/报文元数据提供。
"""

from __future__ import annotations

from typing import Any

# 每个量纲以规范单位（``None`` 为基准）表示；换算公式：value * factor + offset。
# temperature 需要偏移量，单独处理；其余为线性比例。
_LINEAR: dict[str, tuple[str, dict[str, float]]] = {
    "pressure": (
        "Pa",
        {
            "pa": 1.0,
            "kpa": 1_000.0,
            "mpa": 1_000_000.0,
            "bar": 100_000.0,
            "mbar": 100.0,
            "hpa": 100.0,
            "mmhg": 133.322387415,
        },
    ),
    "length": ("m", {"m": 1.0, "cm": 0.01, "mm": 0.001, "km": 1_000.0}),
    "mass": ("kg", {"kg": 1.0, "g": 0.001, "mg": 0.000001, "t": 1_000.0}),
    "volume": ("L", {"l": 1.0, "ml": 0.001, "m3": 1_000.0}),
    "speed": ("m/s", {"m/s": 1.0, "km/h": 1 / 3.6, "mph": 0.44704}),
    "percent": ("%", {"%": 1.0, "percent": 1.0}),
    "time": ("s", {"s": 1.0, "ms": 0.001, "min": 60.0, "h": 3_600.0}),
}

_ALIASES = {
    # temperature
    "c": "c",
    "°c": "c",
    "℃": "c",
    "celsius": "c",
    "f": "f",
    "°f": "f",
    "℉": "f",
    "fahrenheit": "f",
    "k": "k",
    "kelvin": "k",
    # pressure
    "pa": "pa",
    "kpa": "kpa",
    "mpa": "mpa",
    "bar": "bar",
    "mbar": "mbar",
    "hpa": "hpa",
    "mmhg": "mmhg",
    "mm_hg": "mmhg",
    # length
    "m": "m",
    "cm": "cm",
    "mm": "mm",
    "km": "km",
    # mass
    "kg": "kg",
    "g": "g",
    "mg": "mg",
    "t": "t",
    "ton": "t",
    # volume
    "l": "l",
    "ml": "ml",
    "m3": "m3",
    "m³": "m3",
    # speed
    "m/s": "m/s",
    "mps": "m/s",
    "km/h": "km/h",
    "kph": "km/h",
    "mph": "mph",
    # percent / time
    "%": "%",
    "percent": "%",
    "s": "s",
    "sec": "s",
    "ms": "ms",
    "min": "min",
    "h": "h",
}

# 同一符号在不同量纲的歧义（如 ``m`` 既可能是米，也可能是分钟）由调用方显式声明
# 目标单位所在量纲来消解；单独换算时优先采用最常见的量纲解释。
_UNIT_DIMENSION: dict[str, str] = {
    "c": "temperature",
    "f": "temperature",
    "k": "temperature",
    "pa": "pressure",
    "kpa": "pressure",
    "mpa": "pressure",
    "bar": "pressure",
    "mbar": "pressure",
    "hpa": "pressure",
    "mmhg": "pressure",
    "m": "length",
    "cm": "length",
    "mm": "length",
    "km": "length",
    "kg": "mass",
    "g": "mass",
    "mg": "mass",
    "t": "mass",
    "l": "volume",
    "ml": "volume",
    "m3": "volume",
    "m/s": "speed",
    "km/h": "speed",
    "mph": "speed",
    "%": "percent",
    "s": "time",
    "ms": "time",
    "min": "time",
    "h": "time",
}


def normalize_unit(unit: str | None) -> str | None:
    if unit is None:
        return None
    return _ALIASES.get(unit.strip().lower())


def dimension_of(unit: str | None) -> str | None:
    key = normalize_unit(unit)
    return _UNIT_DIMENSION.get(key) if key else None


def _temperature(value: float, source: str, target: str) -> float:
    if source == target:
        return value
    celsius = {"c": value, "f": (value - 32.0) * 5.0 / 9.0, "k": value - 273.15}[source]
    return {"c": celsius, "f": celsius * 9.0 / 5.0 + 32.0, "k": celsius + 273.15}[target]


def convert(value: Any, source_unit: str | None, target_unit: str | None) -> tuple[Any, bool]:
    """换算数值；返回 ``(值, 是否发生换算)``。

    非数值、单位缺失或未知时原样返回，避免边缘侧因点表不全而丢数。
    """
    source = normalize_unit(source_unit)
    target = normalize_unit(target_unit)
    if source is None or target is None or source == target:
        return value, False
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return value, False
    if source in ("c", "f", "k") and target in ("c", "f", "k"):
        return _temperature(float(value), source, target), True
    for _base, table in _LINEAR.values():
        if source in table and target in table:
            # 基准单位仅用于校核量纲一致，实际按比例直接换算。
            return float(value) * table[source] / table[target], True
    return value, False


def convert_fields(
    values: dict[str, Any],
    *,
    target_units: dict[str, str | None],
    source_units: dict[str, str | None],
) -> tuple[dict[str, Any], dict[str, dict[str, str]]]:
    """按字段批量换算，返回换算后的值与 ``{field: {from, to}}`` 明细。"""
    converted = dict(values)
    applied: dict[str, dict[str, str]] = {}
    for field, source_unit in source_units.items():
        target_unit = target_units.get(field)
        if field not in converted or not target_unit:
            continue
        value, changed = convert(converted[field], source_unit, target_unit)
        if changed:
            converted[field] = round(value, 6) if isinstance(value, float) else value
            applied[field] = {"from": str(source_unit), "to": str(target_unit)}
    return converted, applied
