"""mapping-service：规则 CRUD、校验、激活、编译缓存与待治理落库（《05》§1.5）。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from iov_sdk.infra.repo import (
    AuditRepository,
    MappingRepository,
    ModelDefinitionRepository,
    PendingGovernanceRepository,
)
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.mapping.compiler import CompiledMapping, compile_mapping, parse_source
from iov_sdk.modules.mapping.engine import MappingError, apply_mapping


class MappingService:
    def __init__(
        self,
        repo: MappingRepository,
        models: ModelDefinitionRepository,
        pending: PendingGovernanceRepository,
        audit: AuditRepository,
    ) -> None:
        self._repo = repo
        self._models = models
        self._pending = pending
        self._audit = audit
        self._cache: dict[tuple[str, str, str], CompiledMapping] = {}

    async def _dictionaries(self, tenant_id: UUID, rules: list[dict[str, Any]]) -> dict[str, dict[str, str]]:
        resolved: dict[str, dict[str, str]] = {}
        for rule in rules:
            name = rule.get("lookup")
            if not name or name in resolved:
                continue
            entry = await self._repo.get_dictionary(tenant_id, name)
            if entry:
                resolved[name] = entry["entries"]
        return resolved

    async def create(
        self, tenant_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        await self._models.get_version(tenant_id, payload["model_id"], None) or self._raise_model(
            payload["model_id"]
        )
        dictionaries = await self._dictionaries(tenant_id, payload["rules"])
        compile_mapping(payload, dictionary_resolver=dictionaries.get)
        row = await self._repo.create(tenant_id, {**payload, "status": "ACTIVE"})
        await self._repo.deactivate_others(tenant_id, row["mapping_key"], row["mapping_id"])
        self._cache[(str(tenant_id), str(row["mapping_id"]), row["mapping_version"])] = compile_mapping(
            {**payload, "mapping_id": str(row["mapping_id"])}, dictionary_resolver=dictionaries.get
        )
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="mapping.create",
            target=f"mapping/{row['mapping_id']}",
            result="SUCCESS",
            security_critical=False,
            after={"key": row["mapping_key"], "version": row["mapping_version"]},
        )
        return row

    async def get(self, tenant_id: UUID, mapping_id: UUID) -> dict[str, Any]:
        row = await self._repo.get(tenant_id, mapping_id)
        if row is None:
            raise AppError(ErrorCode.MAP_RULE_MISSING, "映射不存在", details={"mappingId": str(mapping_id)})
        return row

    async def list_mappings(
        self, tenant_id: UUID, cursor: str | None, limit: int | None, model_id: str | None
    ) -> tuple[list[dict[str, Any]], str | None]:
        return await self._repo.list_mappings(tenant_id, cursor, limit, model_id)

    async def update(
        self, tenant_id: UUID, mapping_id: UUID, payload: dict[str, Any], *, actor: str
    ) -> dict[str, Any]:
        existing = await self.get(tenant_id, mapping_id)
        if payload["mapping_version"] == existing["mapping_version"]:
            raise AppError(
                ErrorCode.MAPPING_CONFLICT,
                "映射版本不可变，更新必须使用新版本号",
                details={"mappingVersion": existing["mapping_version"]},
            )
        await self._models.get_version(tenant_id, payload["model_id"], None) or self._raise_model(
            payload["model_id"]
        )
        dictionaries = await self._dictionaries(tenant_id, payload["rules"])
        new_payload = {key: value for key, value in payload.items() if key != "mapping_id"}
        compile_mapping(new_payload, dictionary_resolver=dictionaries.get)
        row = await self._repo.create(tenant_id, {**new_payload, "status": "ACTIVE"})
        await self._repo.deactivate_others(tenant_id, row["mapping_key"], row["mapping_id"])
        compiled = compile_mapping(
            {**new_payload, "mapping_id": str(row["mapping_id"])},
            dictionary_resolver=dictionaries.get,
        )
        self._cache[(str(tenant_id), str(row["mapping_id"]), row["mapping_version"])] = compiled
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="mapping.update",
            target=f"mapping/{mapping_id}",
            result="SUCCESS",
            security_critical=False,
            before={"version": existing["mapping_version"]},
            after={"version": row["mapping_version"]},
        )
        return row

    async def delete(self, tenant_id: UUID, mapping_id: UUID, *, actor: str) -> None:
        existing = await self.get(tenant_id, mapping_id)
        if existing["status"] != "DRAFT":
            raise AppError(
                ErrorCode.MAPPING_CONFLICT,
                "仅草稿映射可删除；已发布版本不可变",
                details={"mappingId": str(mapping_id), "status": existing["status"]},
            )
        await self._repo.delete_draft(tenant_id, mapping_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="mapping.delete",
            target=f"mapping/{mapping_id}",
            result="SUCCESS",
            security_critical=True,
        )

    async def activate(self, tenant_id: UUID, mapping_id: UUID, *, actor: str) -> dict[str, Any]:
        row = await self._repo.activate(tenant_id, mapping_id)
        if row is None:
            raise AppError(ErrorCode.MAP_RULE_MISSING, "映射不存在", details={"mappingId": str(mapping_id)})
        await self._repo.deactivate_others(tenant_id, row["mapping_key"], mapping_id)
        await self._audit.append(
            tenant_id,
            actor=actor,
            action="mapping.activate",
            target=f"mapping/{mapping_id}",
            result="SUCCESS",
            security_critical=False,
            after={"status": "ACTIVE"},
        )
        return row

    async def validate(
        self, tenant_id: UUID, *, mapping: dict[str, Any] | None, mapping_id: UUID | None
    ) -> dict[str, Any]:
        if mapping is None and mapping_id is not None:
            mapping = await self.get(tenant_id, mapping_id)
        assert mapping is not None
        errors: list[dict[str, Any]] = []
        targets: list[str] = []
        model = await self._models.get_version(tenant_id, mapping["model_id"], None)
        if model is None:
            errors.append({"code": ErrorCode.MAP_RULE_MISSING.value, "message": "modelId 不存在"})
            return {"valid": False, "errors": errors, "targets": targets}
        spec = model["spec"]
        known = {prop["key"] for prop in spec.get("properties", [])}
        known |= {item["key"] for item in spec.get("events", [])}
        known |= {item["key"] for item in spec.get("services", [])}
        dictionaries = await self._dictionaries(tenant_id, mapping["rules"])
        for index, rule in enumerate(mapping["rules"]):
            try:
                parse_source(rule["source"])
            except AppError as exc:
                errors.append({"rule": index, "code": exc.code, "message": exc.message})
            target = rule["target"]
            head = target.split(".")[0]
            # 物模型属性/事件 key 允许带点（如 video.online），需同时接受完整 target 与首段
            if (
                target not in known
                and head not in known
                and head not in ("alarm", "event", "telemetry")
            ):
                errors.append(
                    {
                        "rule": index,
                        "code": ErrorCode.MAP_RULE_MISSING.value,
                        "message": f"target 不在模型中: {target}",
                    }
                )
            if rule.get("lookup") and rule["lookup"] not in dictionaries:
                errors.append(
                    {
                        "rule": index,
                        "code": ErrorCode.MAP_RULE_MISSING.value,
                        "message": f"lookup 字典不存在: {rule['lookup']}",
                    }
                )
            if target not in targets:
                targets.append(target)
        try:
            compile_mapping(mapping, dictionary_resolver=dictionaries.get)
        except AppError as exc:
            errors.append({"code": exc.code, "message": exc.message, "details": exc.details})
        return {"valid": not errors, "errors": errors, "targets": targets}

    async def compiled_for(
        self, tenant_id: UUID, *, mapping_id: UUID | None, device_id: UUID | None = None
    ) -> CompiledMapping:
        row = await self._repo.get_for_scope(tenant_id, mapping_id, device_id)
        if row is None:
            raise AppError(
                ErrorCode.MAP_RULE_MISSING,
                "未找到可用映射",
                details={"mappingId": str(mapping_id) if mapping_id else None},
            )
        key = (str(tenant_id), str(row["mapping_id"]), row["mapping_version"])
        cached = self._cache.get(key)
        if cached is not None:
            return cached
        dictionaries = await self._dictionaries(tenant_id, row["rules"])
        compiled = compile_mapping(
            {
                "mapping_id": str(row["mapping_id"]),
                "mapping_key": row["mapping_key"],
                "mapping_version": row["mapping_version"],
                "model_id": row["model_id"],
                "scope": row["scope"],
                "rules": row["rules"],
            },
            dictionary_resolver=dictionaries.get,
        )
        self._cache[key] = compiled
        return compiled

    async def record_pending(
        self,
        tenant_id: UUID,
        *,
        mapping_id: UUID | None,
        device_id: UUID | None,
        entries: list[dict[str, Any]],
    ) -> None:
        for entry in entries:
            await self._pending.add(
                tenant_id,
                kind=entry.get("kind", "unknown"),
                mapping_id=mapping_id,
                device_id=device_id,
                source_path=entry.get("sourcePath"),
                raw_value=str(entry.get("rawValue")) if entry.get("rawValue") is not None else None,
            )

    async def list_pending(self, tenant_id: UUID, limit: int = 100) -> list[dict[str, Any]]:
        return await self._pending.list_open(tenant_id, limit)

    async def resolve_pending(self, tenant_id: UUID, pending_id: UUID) -> None:
        await self._pending.resolve(tenant_id, pending_id)

    def apply(
        self,
        compiled: CompiledMapping,
        raw: Any,
        model_spec: dict[str, Any] | None,
    ) -> tuple[dict[str, Any], list[MappingError]]:
        result = apply_mapping(compiled, raw, model_spec)
        return result, result.errors

    def invalidate(self, tenant_id: UUID, mapping_id: UUID) -> None:
        for key in list(self._cache):
            if key[0] == str(tenant_id) and key[1] == str(mapping_id):
                self._cache.pop(key, None)

    @staticmethod
    def _raise_model(model_id: str) -> None:
        raise AppError(ErrorCode.MAP_RULE_MISSING, "modelId 不存在", details={"modelId": model_id})
