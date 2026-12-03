"""映射回放与一致性断言：原始样本 → 标准事件（测试门禁用）。"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

from iov_sdk.modules.mapping.compiler import CompiledMapping, compile_mapping
from iov_sdk.modules.mapping.engine import apply_mapping


@dataclass
class MappingReplayReport:
    total: int = 0
    passed: int = 0
    failed: int = 0
    cases: list[dict[str, Any]] = field(default_factory=list)

    @property
    def success_rate(self) -> float:
        return self.passed / self.total if self.total else 0.0


def replay_mapping(
    mapping: dict[str, Any],
    model_spec: dict[str, Any] | None,
    samples: list[dict[str, Any]],
    *,
    dictionary_resolver=None,
) -> MappingReplayReport:
    compiled: CompiledMapping = compile_mapping(mapping, dictionary_resolver=dictionary_resolver)
    report = MappingReplayReport()
    for index, sample in enumerate(samples):
        result = apply_mapping(compiled, sample, model_spec)
        report.total += 1
        if result.ok:
            report.passed += 1
        else:
            report.failed += 1
        report.cases.append(
            {
                "sample": index,
                "ok": result.ok,
                "values": result.values,
                "units": result.units,
                "errors": [error.__dict__ for error in result.errors],
                "pending": result.pending,
            }
        )
    return report


def simulate_telemetry(model_spec: dict[str, Any], *, seed: int | None = None) -> dict[str, Any]:
    """按物模型生成一条合规遥测样本（仅 testkit）。"""
    rng = random.Random(seed)
    values: dict[str, Any] = {}
    for prop in model_spec.get("properties", []):
        access = prop.get("access", "r")
        if access == "w":
            continue
        ptype = prop.get("type")
        if ptype == "float":
            low = prop.get("min", 0.0)
            high = prop.get("max", 100.0)
            values[prop["key"]] = round(rng.uniform(low, high), 2)
        elif ptype == "int":
            low = int(prop.get("min", 0))
            high = int(prop.get("max", 100))
            values[prop["key"]] = rng.randint(low, high)
        elif ptype == "bool":
            values[prop["key"]] = rng.choice([True, False])
        elif ptype == "enum":
            enum = prop.get("enum") or {}
            values[prop["key"]] = next(iter(enum), "unknown")
        else:
            values[prop["key"]] = "sample"
    return values
