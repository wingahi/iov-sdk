"""治理 API：物模型、映射、驱动与配置（§4.3）。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Body, Depends, Path, Query, Response
from pydantic import Field

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import (
    config_delivery_out,
    config_out,
    driver_out,
    mapping_out,
    model_out,
    to_model,
)
from iov_sdk.contracts.common import ApiModel, Page
from iov_sdk.contracts.governance import (
    ConfigDeliveryOut,
    ConfigOut,
    ConfigPublish,
    DriverConfigPush,
    DriverConfigPushOut,
    DriverHealthOut,
    DriverInstanceListOut,
    DriverInstanceOut,
    DriverInstanceStart,
    DriverInvokeOut,
    DriverInvokeRequest,
    DriverOut,
    DriverSubscribeOut,
    DriverSubscribeRequest,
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
    row = await container.models.create(tenant_id, payload.model_dump(), actor=principal.subject)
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


@router.delete("/models/{model_id}", status_code=204)
async def delete_model(
    model_id: str,
    version: str | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("model:delete")),
    container: Container = Depends(get_container),
) -> Response:
    await container.models.delete(tenant_id, model_id, version=version, actor=principal.subject)
    return Response(status_code=204)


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
    row = await container.mapping.create(tenant_id, payload.model_dump(), actor=principal.subject)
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
    rows, next_cursor = await container.mapping.list_mappings(tenant_id, cursor, limit_param(limit), model_id)
    return Page[MappingOut](items=[mapping_out(row) for row in rows], next_cursor=next_cursor)


@router.put("/mappings/{mapping_id}", response_model=MappingOut)
async def update_mapping(
    mapping_id: UUID,
    payload: MappingUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("mapping:write")),
    container: Container = Depends(get_container),
) -> MappingOut:
    row = await container.mapping.update(tenant_id, mapping_id, payload.model_dump(), actor=principal.subject)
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
    result = await container.mapping.validate(tenant_id, mapping=mapping, mapping_id=payload.mapping_id)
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
    row = await container.driver.register(manifest, tenant_id=tenant_id, actor=principal.subject)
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
    await container.driver.upgrade(tenant_id, driver_id, payload.version, payload.percent, actor=principal.subject)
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


# ---------------------------------------------------------- driver runtime
@router.post(
    "/drivers/{driver_id}/instances",
    response_model=DriverInstanceOut,
    status_code=201,
)
async def start_driver_instance(
    driver_id: UUID,
    payload: DriverInstanceStart,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverInstanceOut:
    row = await container.driver_runtime.start(
        tenant_id,
        driver_id,
        version=payload.version,
        cell_id=payload.cell_id,
        config=payload.config,
        credential=payload.credential,
        actor=principal.subject,
    )
    return to_model(DriverInstanceOut, row)


@router.get("/drivers/{driver_id}/instances", response_model=DriverInstanceListOut)
async def list_driver_instances(
    driver_id: UUID,
    state: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> DriverInstanceListOut:
    rows = await container.driver_runtime.list(driver_id=driver_id, state=state, limit=limit_param(limit))
    return DriverInstanceListOut(items=[to_model(DriverInstanceOut, row) for row in rows])


@router.get("/driver-instances", response_model=DriverInstanceListOut)
async def list_all_driver_instances(
    driver_id: UUID | None = Query(default=None, alias="driverId"),
    cell_id: str | None = Query(default=None, alias="cellId"),
    state: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> DriverInstanceListOut:
    rows = await container.driver_runtime.list(
        driver_id=driver_id,
        cell_id=cell_id,
        state=state,
        limit=limit_param(limit),
    )
    return DriverInstanceListOut(items=[to_model(DriverInstanceOut, row) for row in rows])


@router.get("/driver-instances/{instance_id}", response_model=DriverInstanceOut)
async def get_driver_instance(
    instance_id: UUID,
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> DriverInstanceOut:
    return to_model(DriverInstanceOut, await container.driver_runtime.get(instance_id))


@router.get("/driver-instances/{instance_id}/health", response_model=DriverHealthOut)
async def get_driver_instance_health(
    instance_id: UUID,
    limit: int | None = Query(default=None),
    _: Principal = Depends(require_permission("driver:read")),
    container: Container = Depends(get_container),
) -> DriverHealthOut:
    row = await container.driver_runtime.health(instance_id, limit=limit_param(limit))
    return to_model(DriverHealthOut, row)


@router.post("/driver-instances/{instance_id}/stop", response_model=DriverInstanceOut)
async def stop_driver_instance(
    instance_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverInstanceOut:
    row = await container.driver_runtime.stop(tenant_id, instance_id, actor=principal.subject)
    return to_model(DriverInstanceOut, row)


@router.post("/driver-instances/{instance_id}/restart", response_model=DriverInstanceOut)
async def restart_driver_instance(
    instance_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverInstanceOut:
    row = await container.driver_runtime.restart(tenant_id, instance_id, actor=principal.subject)
    return to_model(DriverInstanceOut, row)


@router.post("/driver-instances/{instance_id}/invoke", response_model=DriverInvokeOut)
async def invoke_driver_instance(
    instance_id: UUID,
    payload: DriverInvokeRequest,
    _: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverInvokeOut:
    result = await container.driver_runtime.invoke(
        instance_id, payload.method, payload.params, timeout_ms=payload.timeout_ms
    )
    return DriverInvokeOut(instance_id=instance_id, method=payload.method, result=result)


@router.post("/driver-instances/{instance_id}/config", response_model=DriverConfigPushOut)
async def push_driver_instance_config(
    instance_id: UUID,
    payload: DriverConfigPush,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverConfigPushOut:
    row = await container.driver_runtime.apply_config(tenant_id, instance_id, payload.config, actor=principal.subject)
    return to_model(DriverConfigPushOut, row)


@router.post(
    "/driver-instances/{instance_id}/subscriptions",
    response_model=DriverSubscribeOut,
    status_code=201,
)
async def subscribe_driver_instance(
    instance_id: UUID,
    payload: DriverSubscribeRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("driver:operate")),
    container: Container = Depends(get_container),
) -> DriverSubscribeOut:
    row = await container.driver_runtime.subscribe(
        tenant_id,
        instance_id,
        payload.device_id,
        event_types=payload.event_types,
    )
    return to_model(DriverSubscribeOut, row)


# ------------------------------------------------------------------ configs
@router.post("/configs", response_model=ConfigOut, status_code=201)
async def publish_config(
    payload: ConfigPublish,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("config:write")),
    container: Container = Depends(get_container),
) -> ConfigOut:
    row = await container.config.publish(tenant_id, payload.model_dump(), actor=principal.subject)
    return config_out(row)


@router.get("/configs", response_model=Page[ConfigOut])
async def list_configs(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("config:read")),
    container: Container = Depends(get_container),
) -> Page[ConfigOut]:
    rows, next_cursor = await container.config.list_versions(tenant_id, cursor, limit_param(limit))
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


# --------------------------------------------------------- config delivery
@router.get("/devices/{device_id}/config", response_model=ConfigDeliveryOut)
async def pull_device_config(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("config:read")),
    container: Container = Depends(get_container),
) -> Any:
    device = await container.registry.get_device(tenant_id, device_id)
    result = await container.config.deliver(
        tenant_id,
        target_type="DEVICE",
        target_id=str(device_id),
        cell_id=device.get("cell_id"),
        site_id=device.get("site_id"),
        device_id=device_id,
    )
    if result is None:
        return Response(status_code=204)
    return config_delivery_out(result["config"], result["delivery"])


@router.get("/edges/{edge_id}/config", response_model=ConfigDeliveryOut)
async def pull_edge_config(
    edge_id: str = Path(min_length=1, max_length=128),
    cell_id: str | None = Query(default=None, alias="cellId"),
    site_id: UUID | None = Query(default=None, alias="siteId"),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("config:read")),
    container: Container = Depends(get_container),
) -> Any:
    result = await container.config.deliver(
        tenant_id,
        target_type="EDGE",
        target_id=edge_id,
        cell_id=cell_id,
        site_id=site_id,
        device_id=f"edge:{edge_id}",
    )
    if result is None:
        return Response(status_code=204)
    return config_delivery_out(result["config"], result["delivery"])
