"""映射规则编译：source 路径解析、transform 安全 AST 白名单、目标校验。"""

from __future__ import annotations

import ast
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any

from iov_sdk.kernel.errors import AppError, ErrorCode

_ALLOWED_CALLS = {
    "abs": abs,
    "round": round,
    "min": min,
    "max": max,
    "int": int,
    "float": float,
    "str": str,
    "len": len,
}

_BIN_OPS = {
    ast.Add: lambda a, b: a + b,
    ast.Sub: lambda a, b: a - b,
    ast.Mult: lambda a, b: a * b,
    ast.Div: lambda a, b: a / b,
    ast.FloorDiv: lambda a, b: a // b,
    ast.Mod: lambda a, b: a % b,
    ast.Pow: lambda a, b: a**b,
}

_CMP_OPS = {
    ast.Eq: lambda a, b: a == b,
    ast.NotEq: lambda a, b: a != b,
    ast.Lt: lambda a, b: a < b,
    ast.LtE: lambda a, b: a <= b,
    ast.Gt: lambda a, b: a > b,
    ast.GtE: lambda a, b: a >= b,
}


@dataclass(frozen=True)
class CompiledRule:
    source: str
    path: tuple[str, ...]
    target: str
    transform: str | None
    expression: ast.Expression | None
    unit: str | None
    enum: dict[str, str] | None
    lookup: str | None
    dictionary: dict[str, str] | None


@dataclass(frozen=True)
class CompiledMapping:
    mapping_id: str
    mapping_key: str
    mapping_version: str
    model_id: str
    scope: dict[str, Any]
    rules: tuple[CompiledRule, ...] = field(default_factory=tuple)


def parse_source(source: str) -> tuple[str, ...]:
    if not source.startswith("$"):
        raise AppError(ErrorCode.MAP_RULE_MISSING, "source 必须以 $ 开头", details={"source": source})
    rest = source[1:]
    if rest.startswith("."):
        rest = rest[1:]
    if not rest:
        raise AppError(ErrorCode.MAP_RULE_MISSING, "source 不能为空", details={"source": source})
    return tuple(part for part in rest.split(".") if part)


def compile_expression(expression: str | None) -> ast.Expression | None:
    if not expression:
        return None
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise AppError(
            ErrorCode.MAP_TYPE_MISMATCH,
            "transform 表达式语法错误",
            details={"transform": expression},
        ) from exc
    _validate_node(tree.body)
    return tree


def _validate_node(node: ast.AST) -> None:
    if isinstance(node, ast.Constant):
        if not isinstance(node.value, (int, float, str, bool)) and node.value is not None:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 常量类型不支持")
        return
    if isinstance(node, ast.Name):
        if node.id not in ("value", "raw", "True", "False", "None"):
            raise AppError(
                ErrorCode.MAP_TYPE_MISMATCH,
                "transform 仅允许引用 value/raw",
                details={"name": node.id},
            )
        return
    if isinstance(node, ast.BinOp):
        if type(node.op) not in _BIN_OPS:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 运算符不支持")
        _validate_node(node.left)
        _validate_node(node.right)
        return
    if isinstance(node, ast.UnaryOp):
        if not isinstance(node.op, (ast.USub, ast.UAdd, ast.Not)):
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 一元运算符不支持")
        _validate_node(node.operand)
        return
    if isinstance(node, ast.Compare):
        for op in node.ops:
            if type(op) not in _CMP_OPS:
                raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 比较运算符不支持")
        _validate_node(node.left)
        for comparator in node.comparators:
            _validate_node(comparator)
        return
    if isinstance(node, ast.BoolOp):
        if not isinstance(node.op, (ast.And, ast.Or)):
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 布尔运算符不支持")
        for value in node.values:
            _validate_node(value)
        return
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name) or node.func.id not in _ALLOWED_CALLS:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 函数不在白名单")
        if node.keywords:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 不支持关键字参数")
        for arg in node.args:
            _validate_node(arg)
        return
    if isinstance(node, ast.IfExp):
        _validate_node(node.test)
        _validate_node(node.body)
        _validate_node(node.orelse)
        return
    raise AppError(ErrorCode.MAP_TYPE_MISMATCH, f"transform 不允许的语法: {type(node).__name__}")


def evaluate_expression(expression: ast.Expression, value: Any, raw: dict[str, Any]) -> Any:
    return _eval(expression.body, {"value": value, "raw": raw})


def compile_suppression(expression: str) -> ast.Expression:
    """抑制表达式（如 ``temp < 80``）允许引用事件 payload 字段。"""
    try:
        tree = ast.parse(expression, mode="eval")
    except SyntaxError as exc:
        raise AppError(
            ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 语法错误", details={"expression": expression}
        ) from exc
    _validate_suppression(tree.body)
    return tree


def _validate_suppression(node: ast.AST) -> None:
    if isinstance(node, ast.Name):
        if node.id in ("True", "False", "None"):
            return
        return
    if isinstance(node, ast.Constant):
        if isinstance(node.value, (int, float, str, bool)) or node.value is None:
            return
        raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 常量类型不支持")
    if isinstance(node, ast.BinOp):
        if type(node.op) not in _BIN_OPS:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 运算符不支持")
        _validate_suppression(node.left)
        _validate_suppression(node.right)
        return
    if isinstance(node, ast.UnaryOp):
        if not isinstance(node.op, (ast.USub, ast.UAdd, ast.Not)):
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 一元运算符不支持")
        _validate_suppression(node.operand)
        return
    if isinstance(node, ast.Compare):
        for op in node.ops:
            if type(op) not in _CMP_OPS:
                raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 比较运算符不支持")
        _validate_suppression(node.left)
        for comparator in node.comparators:
            _validate_suppression(comparator)
        return
    if isinstance(node, ast.BoolOp):
        if not isinstance(node.op, (ast.And, ast.Or)):
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 布尔运算符不支持")
        for value in node.values:
            _validate_suppression(value)
        return
    if isinstance(node, ast.Call):
        if not isinstance(node.func, ast.Name) or node.func.id not in _ALLOWED_CALLS:
            raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 函数不在白名单")
        for arg in node.args:
            _validate_suppression(arg)
        return
    raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "suppressExpr 不允许的语法")


def evaluate_suppression(expression: ast.Expression, payload: dict[str, Any]) -> bool:
    return bool(_eval(expression.body, {**payload, "value": None, "raw": payload}))


def _eval(node: ast.AST, env: dict[str, Any]) -> Any:
    if isinstance(node, ast.Constant):
        return node.value
    if isinstance(node, ast.Name):
        if node.id == "True":
            return True
        if node.id == "False":
            return False
        if node.id == "None":
            return None
        return env.get(node.id)
    if isinstance(node, ast.BinOp):
        return _BIN_OPS[type(node.op)](_eval(node.left, env), _eval(node.right, env))
    if isinstance(node, ast.UnaryOp):
        operand = _eval(node.operand, env)
        if isinstance(node.op, ast.USub):
            return -operand
        if isinstance(node.op, ast.UAdd):
            return +operand
        return not operand
    if isinstance(node, ast.Compare):
        left = _eval(node.left, env)
        for op, comparator in zip(node.ops, node.comparators, strict=True):
            right = _eval(comparator, env)
            if not _CMP_OPS[type(op)](left, right):
                return False
            left = right
        return True
    if isinstance(node, ast.BoolOp):
        values = [_eval(value, env) for value in node.values]
        return all(values) if isinstance(node.op, ast.And) else any(values)
    if isinstance(node, ast.Call):
        assert isinstance(node.func, ast.Name)
        func = _ALLOWED_CALLS[node.func.id]
        return func(*[_eval(arg, env) for arg in node.args])
    if isinstance(node, ast.IfExp):
        return _eval(node.body, env) if _eval(node.test, env) else _eval(node.orelse, env)
    raise AppError(ErrorCode.MAP_TYPE_MISMATCH, "transform 求值失败")


def compile_mapping(
    payload: dict[str, Any],
    *,
    dictionary_resolver: Callable[[str], dict[str, str] | None] | None = None,
) -> CompiledMapping:
    rules: list[CompiledRule] = []
    for rule in payload["rules"]:
        path = parse_source(rule["source"])
        expression = compile_expression(rule.get("transform"))
        dictionary: dict[str, str] | None = None
        lookup = rule.get("lookup")
        if lookup:
            if dictionary_resolver is None:
                raise AppError(
                    ErrorCode.MAP_RULE_MISSING,
                    "lookup 字典不可用",
                    details={"lookup": lookup},
                )
            dictionary = dictionary_resolver(lookup)
            if not dictionary:
                raise AppError(
                    ErrorCode.MAP_RULE_MISSING,
                    "lookup 字典不存在",
                    details={"lookup": lookup},
                )
        rules.append(
            CompiledRule(
                source=rule["source"],
                path=path,
                target=rule["target"],
                transform=rule.get("transform"),
                expression=expression,
                unit=rule.get("unit"),
                enum=rule.get("enum"),
                lookup=lookup,
                dictionary=dictionary,
            )
        )
    return CompiledMapping(
        mapping_id=str(payload.get("mapping_id", "")),
        mapping_key=payload["mapping_key"],
        mapping_version=payload["mapping_version"],
        model_id=payload["model_id"],
        scope=payload.get("scope", {}),
        rules=tuple(rules),
    )


def resolve_path(payload: Any, path: tuple[str, ...]) -> Any:
    current = payload
    for segment in path:
        if isinstance(current, dict) and segment in current:
            current = current[segment]
        elif isinstance(current, list) and segment.isdigit():
            index = int(segment)
            if index >= len(current):
                raise KeyError(segment)
            current = current[index]
        else:
            raise KeyError(segment)
    return current
