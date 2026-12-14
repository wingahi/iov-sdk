"""映射执行：逐字段转换、类型/单位/枚举校验，失败不污染标准事件。"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any

from iov_sdk.modules.mapping.compiler import (
    CompiledMapping,
    CompiledRule,
    evaluate_expression,
    resolve_path,
)


@dataclass
class MappingError:
    code: str
    message: str
    rule: str | None = None
    target: str | None = None
    raw_value: Any = None


@dataclass
class MappingResult:
    values: dict[str, Any] = field(default_factory=dict)
    units: dict[str, str] = field(default_factory=dict)
    errors: list[MappingError] = field(default_factory=list)
    pending: list[dict[str, Any]] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.errors


def _assign(values: dict[str, Any], target: str, value: Any) -> None:
    if "." not in target:
        values[target] = value
        return
    head, _, tail = target.partition(".")
    node = values.setdefault(head, {})
    if not isinstance(node, dict):
        values[head] = {target: value}
        return
    node[tail] = value


def _property_spec(model_spec: dict[str, Any] | None, target: str) -> dict[str, Any] | None:
    if model_spec is None or "." in target:
        return None
    for prop in model_spec.get("properties", []):
        if prop.get("key") == target:
            return prop
    return None


def _coerce(value: Any, prop: dict[str, Any] | None) -> tuple[Any, str | None]:
    if prop is None:
        return value, None
    ptype = prop.get("type")
    if ptype in ("float", "int"):
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            return None, "type_mismatch"
        if ptype == "int" and int(value) != value:
            return None, "type_mismatch"
        if prop.get("min") is not None and value < prop["min"]:
            return None, "out_of_range"
        if prop.get("max") is not None and value > prop["max"]:
            return None, "out_of_range"
        return (int(value) if ptype == "int" else float(value)), None
    if ptype == "bool" and not isinstance(value, bool):
        return None, "type_mismatch"
    if ptype == "string" and not isinstance(value, str):
        return None, "type_mismatch"
    if ptype == "enum":
        allowed = (prop.get("enum") or {}).values()
        if value not in allowed:
            return None, "enum_unknown"
    return value, None


def _apply_rule(
    rule: CompiledRule, raw: Any, model_spec: dict[str, Any] | None
) -> tuple[Any, MappingError | None, dict[str, Any] | None, str | None]:
    try:
        value = resolve_path(raw, rule.path)
    except KeyError:
        return (
            None,
            MappingError("MAP_RULE_MISSING", f"源字段缺失: {rule.source}", rule.source, rule.target),
            None,
            None,
        )
    if rule.expression is not None:
        try:
            value = evaluate_expression(rule.expression, value, raw if isinstance(raw, dict) else {})
        except (ZeroDivisionError, TypeError, ValueError):
            return (
                None,
                MappingError("MAP_TYPE_MISMATCH", "transform 求值失败", rule.source, rule.target, value),
                None,
                None,
            )
    if rule.enum:
        mapped = rule.enum.get(str(value))
        if mapped is None:
            return (
                None,
                MappingError("MAP_ENUM_UNKNOWN", f"未知枚举值: {value}", rule.source, rule.target, value),
                {
                    "kind": "enum",
                    "sourcePath": rule.source,
                    "target": rule.target,
                    "rawValue": str(value),
                },
                None,
            )
        value = mapped
    if rule.dictionary is not None:
        mapped = rule.dictionary.get(str(value))
        if mapped is None:
            return (
                None,
                MappingError("MAP_ENUM_UNKNOWN", f"字典未收录编码: {value}", rule.source, rule.target, value),
                {
                    "kind": "lookup",
                    "sourcePath": rule.source,
                    "target": rule.target,
                    "rawValue": str(value),
                    "lookup": rule.lookup,
                },
                None,
            )
        value = mapped
    coerced, err = _coerce(value, _property_spec(model_spec, rule.target))
    if err is not None:
        return (
            None,
            MappingError(
                "MAP_TYPE_MISMATCH" if err != "enum_unknown" else "MAP_ENUM_UNKNOWN",
                f"字段校验失败: {err}",
                rule.source,
                rule.target,
                value,
            ),
            None,
            None,
        )
    return coerced, None, None, rule.unit


def apply_mapping(
    compiled: CompiledMapping,
    raw: Any,
    model_spec: dict[str, Any] | None = None,
) -> MappingResult:
    result = MappingResult()
    for rule in compiled.rules:
        value, error, pending, unit = _apply_rule(rule, raw, model_spec)
        if pending is not None:
            result.pending.append({**pending, "mappingId": compiled.mapping_id})
        if error is not None:
            result.errors.append(error)
            continue
        _assign(result.values, rule.target, value)
        if unit:
            result.units[rule.target] = unit
    return result
