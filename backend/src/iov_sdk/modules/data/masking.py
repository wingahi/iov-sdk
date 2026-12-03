"""分级脱敏 L1~L4：查询/导出/订阅统一策略层（《05》§3.7）。

L1 公开不脱敏；L2 内部按角色可见；L3 个人信息默认掩码；L4 健康/生物特征默认脱敏。
同一策略在 data-service 与 northbound 复用，避免口径分叉。
"""

from __future__ import annotations

import hashlib
from dataclasses import dataclass, field
from typing import Any

LEVEL_RANK = {"L1": 1, "L2": 2, "L3": 3, "L4": 4}


@dataclass(frozen=True)
class MaskingPolicy:
    field: str
    level: str
    strategy: str
    roles: frozenset[str] = field(default_factory=frozenset)

    def visible_to(self, roles: set[str]) -> bool:
        return "*" in roles or bool(self.roles & roles)


def build_policies(rows: list[dict[str, Any]]) -> list[MaskingPolicy]:
    policies: list[MaskingPolicy] = []
    for row in rows:
        policies.append(
            MaskingPolicy(
                field=row["field"],
                level=row["level"],
                strategy=row["strategy"],
                roles=frozenset(row.get("roles") or []),
            )
        )
    return policies


def mask_value(value: Any, strategy: str) -> Any:
    if value is None:
        return None
    text = str(value)
    if strategy == "email":
        local, _, domain = text.partition("@")
        if not domain:
            return "***"
        return f"{local[:1]}***@{domain}"
    if strategy == "phone":
        if len(text) <= 7:
            return "***"
        return f"{text[:3]}****{text[-4:]}"
    if strategy == "hash":
        return hashlib.sha256(text.encode("utf-8")).hexdigest()[:16]
    return "***"


def _apply_path(record: dict[str, Any], path: str, policy: MaskingPolicy) -> bool:
    segments = path.split(".")
    node: Any = record
    for segment in segments[:-1]:
        if not isinstance(node, dict) or segment not in node:
            return False
        node = node[segment]
    leaf = segments[-1]
    if not isinstance(node, dict) or leaf not in node:
        return False
    node[leaf] = mask_value(node[leaf], policy.strategy)
    return True


def apply_masking(
    records: list[dict[str, Any]],
    policies: list[MaskingPolicy],
    roles: set[str],
) -> tuple[list[dict[str, Any]], dict[str, int]]:
    """按角色执行脱敏；返回 (脱敏后记录, 按级别命中计数)。"""
    hits = {"L1": 0, "L2": 0, "L3": 0, "L4": 0}
    optional = [policy for policy in policies if not policy.visible_to(roles)]
    if not optional:
        return records, hits
    masked_records: list[dict[str, Any]] = []
    for record in records:
        copy = _deep_copy(record)
        for policy in optional:
            if _apply_path(copy, policy.field, policy):
                hits[policy.level] = hits.get(policy.level, 0) + 1
        masked_records.append(copy)
    return masked_records, hits


def _deep_copy(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _deep_copy(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_deep_copy(item) for item in value]
    return value
