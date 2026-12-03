"""治理 API：物模型、映射、驱动与配置（§4.3）。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Query, Response
from pydantic import Field

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import config_out, driver_out, mapping_out, model_out
from iov_sdk.contracts.common import ApiModel, Page
from iov_sdk.contracts.governance import (
    ConfigOut,
    ConfigPublish,
    DriverOut,
    DriverUpgradeRequest,
    MappingCreate,
    MappingOut,
    MappingUpdate,
    MappingValidateRequest,
    MappingValidateResult,
    ModelDefinitionCreate,
    ModelOut,
)
from iov_sdk.kernel import Principal

router = APIRouter(prefix="/v1", tags=["governance"])


class ModelPublishRequest(ApiModel):
    definition_id: UUID | None = None
    sample: dict[str, Any] | None = Field(default=None)


# ------------------------------------------------------------------- models
@router.post("/models", response_model=ModelOut, status_code=201)
async def create_model(
    payload: ModelDefinitionCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("model:write")),
    container: Container = Depends(get_container),
) -> ModelOut:
    row = await container.models.create(
        tenant_id, payload.model_dump(), actor=principal.subject
    )
    return model_out(row)


@router.get("/models", response_model=Page[ModelOut])
async def list_models(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("model:read")),
    container: Container = Depends(get_container),
) -> Page[ModelOut]:
    rows, next_cursor = await container.models.list_models(tenant_id, cursor, limit_param(limit))
    return Page[ModelOut](items=[model_out(row) for row in rows], next_cursor=next_cursor)


@router.get("/models/{model_id}", response_model=ModelOut)
async def get_model(
    model_id: str,
    version: str | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("model:read")),
    container: Container = Depends(get_container),
) -> ModelOut:
    return model_out(await container.models.get_model(tenant_id, model_id, version))


@router.get("/models/{model_id}/versions", response_model=Page[ModelOut])
async def list_model_versions(
    model_id: str,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("model:read")),
    container: Container = Depends(get_container),
) -> Page[ModelOut]:
    rows = await container.models.list_versions(tenant_id, model_id)
    return Page[ModelOut](items=[model_out(row) for row in rows], next_cursor=None)


@router.post("/models/{model_id}/publish", response_model=ModelOut)
async def publish_model(
    model_id: str,
    payload: ModelPublishRequest = Body(default=ModelPublishRequest()),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("model:publish")),
    container: Container = Depends(get_container),
) -> ModelOut:
    if payload.definition_id is not None:
        row = await container.models.publish(
            tenant_id, payload.definition_id, actor=principal.subject, sample=payload.sample
        )
    else:
        latest = await container.models.get_model(tenant_id, model_id, None)
        row = await container.models.publish(
            tenant_id, latest["definition_id"], actor=principal.subject, sample=payload.sample
        )
    return model_out(row)


# ----------------------------------------------------------------- mappings
@router.post("/mappings", response_model=MappingOut, status_code=201)
async def create_mapping(
    payload: MappingCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> MappingOut:
    row = await container.mapping.create(
        tenant_id, payload.model_dump(), actor=principal.subject
    )
    return mapping_out(row)


@router.get("/mappings", response_model=Page[MappingOut])
async def list_mappings(
    model_id: str | None = Query(default=None, alias="modelId"),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("mapping:read")),
    container: Container = Depends(get_container),
) -> Page[MappingOut]:
    rows, next_cursor = await container.mapping.list_mappings(
        tenant_id, cursor, limit_param(limit), model_id
    )
    return Page[MappingOut](items=[mapping_out(row) for row in rows], next_cursor=next_cursor)


@router.put("/mappings/{mapping_id}", response_model=MappingOut)
async def update_mapping(
    mapping_id: UUID,
    payload: MappingUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> MappingOut:
    row = await container.mapping.update(
        tenant_id, mapping_id, payload.model_dump(), actor=principal.subject
    )
    return mapping_out(row)


@router.delete("/mappings/{mapping_id}", status_code=204)
async def delete_mapping(
    mapping_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.mapping.delete(tenant_id, mapping_id, actor=principal.subject)
    return Response(status_code=204)


@router.post("/mappings/validate", response_model=MappingValidateResult)
async def validate_mapping(
    payload: MappingValidateRequest,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> MappingValidateResult:
    mapping = payload.mapping.model_dump() if payload.mapping else None
    result = await container.mapping.validate(
        tenant_id, mapping=mapping, mapping_id=payload.mapping_id
    )
    return MappingValidateResult.model_validate(result)


@router.post("/mappings/{mapping_id}/validate", response_model=MappingValidateResult)
async def validate_existing_mapping(
    mapping_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> MappingValidateResult:
    result = await container.mapping.validate(tenant_id, mapping=None, mapping_id=mapping_id)
    return MappingValidateResult.model_validate(result)


# ------------------------------------------------------------------ drivers
@router.post("/drivers", response_model=DriverOut, status_code=201)
async def register_driver(
    manifest: dict[str, Any] = Body(...),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:write")),
    container: Container = Depends(get_container),
) -> DriverOut:
    row = await container.driver.register(
        manifest, tenant_id=tenant_id, actor=principal.subject
    )
    return driver_out(row)


@router.get("/drivers", response_model=Page[DriverOut])
async def list_drivers(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> Page[DriverOut]:
    rows, next_cursor = await container.driver.list_drivers(cursor, limit_param(limit))
    return Page[DriverOut](items=[driver_out(row) for row in rows], next_cursor=next_cursor)


@router.get("/drivers/{driver_id}", response_model=DriverOut)
async def get_driver(
    driver_id: UUID,
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> DriverOut:
    return driver_out(await container.driver.get(driver_id))


@router.post("/drivers/{driver_id}/upgrade", response_model=DriverOut)
async def upgrade_driver(
    driver_id: UUID,
    payload: DriverUpgradeRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:upgrade")),
    container: Container = Depends(get_container),
) -> DriverOut:
    await container.driver.upgrade(
        tenant_id, driver_id, payload.version, payload.percent, actor=principal.subject
    )
    return driver_out(await container.driver.get(driver_id))


@router.post("/drivers/{driver_id}/rollback", response_model=DriverOut)
async def rollback_driver(
    driver_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:upgrade")),
    container: Container = Depends(get_container),
) -> DriverOut:
    await container.driver.rollback(tenant_id, driver_id, actor=principal.subject)
    return driver_out(await container.driver.get(driver_id))


# ------------------------------------------------------------------ configs
@router.post("/configs", response_model=ConfigOut, status_code=201)
async def publish_config(
    payload: ConfigPublish,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("config:write")),
    container: Container = Depends(get_container),
) -> ConfigOut:
    row = await container.config.publish(
        tenant_id, payload.model_dump(), actor=principal.subject
    )
    return config_out(row)


@router.get("/configs", response_model=Page[ConfigOut])
async def list_configs(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("config:read")),
    container: Container = Depends(get_container),
) -> Page[ConfigOut]:
    rows, next_cursor = await container.config.list_versions(
        tenant_id, cursor, limit_param(limit)
    )
    return Page[ConfigOut](items=[config_out(row) for row in rows], next_cursor=next_cursor)


@router.post("/configs/{version_id}/rollback", response_model=ConfigOut)
async def rollback_config(
    version_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("config:write")),
    container: Container = Depends(get_container),
) -> ConfigOut:
    row = await container.config.rollback(tenant_id, version_id, actor=principal.subject)
    return config_out(row)
