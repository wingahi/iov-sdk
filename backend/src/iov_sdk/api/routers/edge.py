"""边缘代理 API：注册、本地归一入队、断网补传与状态（《05》§1.12）。"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Path, Query, Response

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, limit_param, require_permission, tenant_scope
from iov_sdk.api.serializers import to_model
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.edge import (
    EdgeAgentOut,
    EdgeAgentUpsert,
    EdgeFlushOut,
    EdgeFlushRequest,
    EdgeIngestOut,
    EdgeIngestRequest,
    EdgeStatusOut,
)
from iov_sdk.kernel import Principal

router = APIRouter(prefix="/v1", tags=["edge"])


@router.put("/edges/{edge_id}", response_model=EdgeAgentOut)
async def upsert_edge_agent(
    payload: EdgeAgentUpsert,
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("edge:write")),
    container: Container = Depends(get_container),
) -> Any:
    row = await container.edge.upsert(
        tenant_id,
        edge_id,
        payload.model_dump(),
        actor=principal.subject,
    )
    return to_model(EdgeAgentOut, row)


@router.get("/edges", response_model=Page[EdgeAgentOut])
async def list_edge_agents(
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("edge:read")),
    container: Container = Depends(get_container),
) -> Page[EdgeAgentOut]:
    rows, next_cursor = await container.edge.list(tenant_id, cursor, limit_param(limit))
    return Page[EdgeAgentOut](
        items=[to_model(EdgeAgentOut, row) for row in rows], next_cursor=next_cursor
    )


@router.get("/edges/{edge_id}", response_model=EdgeAgentOut)
async def get_edge_agent(
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("edge:read")),
    container: Container = Depends(get_container),
) -> EdgeAgentOut:
    return to_model(EdgeAgentOut, await container.edge.get(tenant_id, edge_id))


@router.delete("/edges/{edge_id}", status_code=204)
async def delete_edge_agent(
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("edge:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.edge.delete(tenant_id, edge_id, actor=principal.subject)
    return Response(status_code=204)


@router.post("/edges/{edge_id}/ingest", response_model=EdgeIngestOut)
async def ingest_edge_data(
    payload: EdgeIngestRequest,
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("edge:ingest")),
    container: Container = Depends(get_container),
) -> EdgeIngestOut:
    result = await container.edge.ingest(
        tenant_id,
        edge_id,
        payload.model_dump(),
        actor=principal.subject,
    )
    return to_model(EdgeIngestOut, result)


@router.post("/edges/{edge_id}/flush", response_model=EdgeFlushOut)
async def flush_edge_spool(
    payload: EdgeFlushRequest,
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("edge:replay")),
    container: Container = Depends(get_container),
) -> EdgeFlushOut:
    result = await container.edge.flush(
        tenant_id,
        edge_id,
        online=payload.online,
        batch=payload.batch,
        actor=principal.subject,
    )
    return to_model(EdgeFlushOut, result)


@router.get("/edges/{edge_id}/status", response_model=EdgeStatusOut)
async def edge_agent_status(
    edge_id: str = Path(min_length=1, max_length=128),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("edge:read")),
    container: Container = Depends(get_container),
) -> EdgeStatusOut:
    return to_model(EdgeStatusOut, await container.edge.status(tenant_id, edge_id))
