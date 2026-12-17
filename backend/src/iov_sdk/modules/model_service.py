"""model-service：物模型定义、版本、校验、发布与兼容性检查（《05》§1.4）。

模型版本 semver 且不可变：新增可选字段升 minor；删除字段或改类型必须升 major，
否则拒绝发布。旧版本保留供事件追溯与回放。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import AuditRepository, ModelDefinitionRepository
from iov_sdk.kernel import parse_semver
from iov_sdk.kernel.errors import AppError, ErrorCode


def _index(items: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
    return {item["key"]: item for item in items}


class ModelService:
    def __init__(self, repo: ModelDefinitionRepository, audit: AuditRepository) -> None:
        self._repo = repo
        self._audit = audit

    async def create(self, tenant_id: UUID, payload: dict[str, Any], *, actor: str) -> dict[str, Any]:
        existing = await self._repo.get_version(tenant_id, payload["model_id"], payload["model_version"])
        if existing is not None:
            raise AppError(
                ErrorCode.INVALID_ARGUMENT,
                "模型版本不可变，已存在",
                details={"modelId": payload["model_id"], "modelVersion": payload["model_version"]},
            )
        latest = await self._repo.latest(tenant_id, payload["model_id"])
        if latest is not None:
            violations = check_compatibility(latest["spec"], payload, payload["model_version"], latest["model_version"])
            if violations:
                raise AppError(
                    ErrorCode.INVALID_ARGUMENT,
                    "模型变更与版本号不兼容",
                    details={"violations": violations},
                )
        row = await self._repo.create(tenant_id, payload)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="model.create",
            target=f"model/{payload['model_id']}@{payload['model_version']}",
            result="SUCCESS",
            security_critical=False,
            after={"status": row["status"]},
        )
        return row

    async def get(self, tenant_id: UUID, definition_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, definition_id)
        if row is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "模型不存在", details={"definitionId": str(definition_id)})
        return row

    async def get_model(self, tenant_id: UUID, model_id: str, model_version: str | None) -> dict[str, Any]:
        row = await self._repo.get_version(tenant_id, model_id, model_version)
        if row is None and model_version is None:
            row = await self._repo.latest(tenant_id, model_id)
        if row is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "模型版本不存在", details={"modelId": model_id})
        return row

    async def list_versions(self, tenant_id: UUID, model_id: str) -> list[dict[str, Any]]:
        return await self._repo.list_versions(tenant_id, model_id)

    async def list_models(
        self, tenant_id: UUID, cursor: str | None, limit: int | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_models(tenant_id, cursor, limit)

    async def publish(
        self, tenant_id: UUID, definition_id: UUID, *, actor: str, sample: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, definition_id)
        if row is None:
            raise AppError(ErrorCode.INVALID_ARGUMENT, "模型不存在", details={"definitionId": str(definition_id)})
        if sample is not None:
            validate_sample(row["spec"], sample)
        published = await self._repo.publish(tenant_id, definition_id)
        if published is None:
            return row
        await self._repo.deprecate_previous(tenant_id, row["model_id"], definition_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="model.publish",
            target=f"model/{row['model_id']}@{row['model_version']}",
            result="SUCCESS",
            security_critical=False,
            before={"status": row["status"]},
            after={"status": "PUBLISHED"},
        )
        return published

    async def delete(
        self, tenant_id: UUID, model_id: str, *, version: str | None, actor: str
    ) -> None:
        if version:
            row = await self._repo.get_version(tenant_id, model_id, version)
            candidates = [row] if row else []
        else:
            candidates = await self._repo.list_versions(tenant_id, model_id)
        if not candidates:
            raise AppError(
                ErrorCode.MODEL_NOT_FOUND,
                "物模型版本不存在",
                details={"modelId": model_id, "version": version},
            )
        published = [item["model_version"] for item in candidates if item["status"] == "PUBLISHED"]
        if published:
            raise AppError(
                ErrorCode.MODEL_IN_USE,
                "已发布物模型版本不可删除",
                details={"modelId": model_id, "published": published},
            )
        referenced = await self._repo.count_active_mappings(tenant_id, model_id)
        if referenced:
            raise AppError(
                ErrorCode.MODEL_IN_USE,
                "物模型仍被映射引用，需先删除映射",
                details={"modelId": model_id, "mappings": referenced},
            )
        await self._repo.delete_versions(tenant_id, model_id, version)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="model.delete",
            target=f"model/{model_id}" + (f"@{version}" if version else ""),
            result="SUCCESS",
            security_critical=True,
            before={"versions": [item["model_version"] for item in candidates]},
        )


def check_compatibility(
    previous: dict[str, Any],
    candidate: dict[str, Any],
    candidate_version: str,
    previous_version: str,
) -> list[dict[str, Any]]:
    """校验版本号与变更幅度匹配；返回违规明细（空表示通过）。"""
    violations: list[dict[str, Any]] = []
    same_major = parse_semver(candidate_version)[:1] == parse_semver(previous_version)[:1]
    if not same_major:
        return violations

    prev_props = _index(previous.get("properties", []))
    next_props = _index(candidate.get("properties", []))
    for key, prev in prev_props.items():
        if key not in next_props:
            violations.append({"kind": "property.removed", "key": key})
            continue
        if next_props[key].get("type") != prev.get("type"):
            violations.append({"kind": "property.type_changed", "key": key})
        if next_props[key].get("access") != prev.get("access"):
            violations.append({"kind": "property.access_changed", "key": key})

    for section, name in (("events", "event"), ("services", "service")):
        prev_items = _index(previous.get(section, []))
        next_items = _index(candidate.get(section, []))
        for key in prev_items:
            if key not in next_items:
                violations.append({"kind": f"{name}.removed", "key": key})

    # 同 major 下存在破坏性变更即违规；必须升 major。
    return violations if same_major else []


def validate_sample(spec: dict[str, Any], sample: dict[str, Any]) -> None:
    """发布前样本回放：字段类型/范围/枚举校验，失败返回 EVT_SCHEMA_INVALID。"""
    properties = _index(spec.get("properties", []))
    errors: list[dict[str, Any]] = []
    for key, value in sample.items():
        prop = properties.get(key)
        if prop is None:
            errors.append({"field": key, "error": "unknown_property"})
            continue
        ptype = prop.get("type")
        if ptype in ("float", "int"):
            if not isinstance(value, (int, float)) or isinstance(value, bool):
                errors.append({"field": key, "error": "type_mismatch", "expected": ptype})
                continue
            if ptype == "int" and int(value) != value:
                errors.append({"field": key, "error": "type_mismatch", "expected": "int"})
                continue
            if prop.get("min") is not None and value < prop["min"]:
                errors.append({"field": key, "error": "out_of_range"})
            if prop.get("max") is not None and value > prop["max"]:
                errors.append({"field": key, "error": "out_of_range"})
        elif ptype == "bool" and not isinstance(value, bool):
            errors.append({"field": key, "error": "type_mismatch", "expected": "bool"})
        elif ptype == "enum":
            enum = prop.get("enum") or {}
            if str(value) not in enum and value not in enum:
                errors.append({"field": key, "error": "enum_unknown"})
    if errors:
        raise AppError(ErrorCode.EVT_SCHEMA_INVALID, "样本回放校验失败", details={"errors": errors})
