"""北向入站 Webhook API（《05》§1.11）。

两类端点：

- 配置管理：租户管理员注册回调配置与 HMAC 密钥，并查询投递结果；
- 入站接收：业务系统按 ``X-IOV-Timestamp/Nonce/Signature/Idempotency-Key``
  直接推送，平台验签、防重放、幂等落库。入站端点不复用设备/边缘身份。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Request, Response
from fastapi.responses import JSONResponse

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, limit_param, require_permission, tenant_scope
from iov_sdk.api.serializers import (
    dump,
    inbound_delivery_out,
    inbound_webhook_out,
)
from iov_sdk.contracts.runtime import (
    InboundWebhookCreate,
    InboundWebhookDeliveryListOut,
    InboundWebhookDeliveryOut,
    InboundWebhookListOut,
    InboundWebhookOut,
    InboundWebhookUpdate,
)
from iov_sdk.kernel import Principal
from iov_sdk.modules.stream.inbound import client_ip

router = APIRouter(prefix="/v1", tags=["inbound-webhook"])


# ------------------------------------------------------------------ configs
@router.post("/inbound-webhooks", response_model=InboundWebhookOut, status_code=201)
async def create_inbound_webhook(
    payload: InboundWebhookCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("inbound_webhook:write")),
    container: Container = Depends(get_container),
) -> InboundWebhookOut:
    row = await container.inbound_webhooks.create(
        tenant_id,
        name=payload.name,
        description=payload.description,
        secret=payload.secret,
        clock_skew_s=payload.clock_skew_s,
        actor=principal.subject,
    )
    return inbound_webhook_out(row)


@router.get("/inbound-webhooks", response_model=InboundWebhookListOut)
async def list_inbound_webhooks(
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("inbound_webhook:read")),
    container: Container = Depends(get_container),
) -> InboundWebhookListOut:
    rows = await container.inbound_webhooks.list(tenant_id)
    return InboundWebhookListOut(items=[inbound_webhook_out(row) for row in rows])


@router.get("/inbound-webhooks/{webhook_id}", response_model=InboundWebhookOut)
async def get_inbound_webhook(
    webhook_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("inbound_webhook:read")),
    container: Container = Depends(get_container),
) -> InboundWebhookOut:
    row = await container.inbound_webhooks.get(tenant_id, webhook_id)
    return inbound_webhook_out(row)


@router.patch("/inbound-webhooks/{webhook_id}", response_model=InboundWebhookOut)
async def update_inbound_webhook(
    webhook_id: UUID,
    payload: InboundWebhookUpdate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("inbound_webhook:write")),
    container: Container = Depends(get_container),
) -> InboundWebhookOut:
    row = await container.inbound_webhooks.set_status(
        tenant_id, webhook_id, payload.status, actor=principal.subject
    )
    return inbound_webhook_out(row)


@router.delete("/inbound-webhooks/{webhook_id}", status_code=204)
async def delete_inbound_webhook(
    webhook_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("inbound_webhook:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.inbound_webhooks.delete(tenant_id, webhook_id, actor=principal.subject)
    return Response(status_code=204)


# --------------------------------------------------------------- deliveries
@router.get(
    "/inbound-webhooks/{webhook_id}/deliveries",
    response_model=InboundWebhookDeliveryListOut,
)
async def list_inbound_deliveries(
    webhook_id: UUID,
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("inbound_webhook:read")),
    container: Container = Depends(get_container),
) -> InboundWebhookDeliveryListOut:
    rows, next_cursor = await container.inbound_webhooks.list_deliveries(
        tenant_id, webhook_id, cursor=cursor, limit=limit_param(limit)
    )
    return InboundWebhookDeliveryListOut(
        items=[inbound_delivery_out(row) for row in rows], next_cursor=next_cursor
    )


@router.get(
    "/inbound-webhooks/{webhook_id}/deliveries/{delivery_id}",
    response_model=InboundWebhookDeliveryOut,
)
async def get_inbound_delivery(
    webhook_id: UUID,
    delivery_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("inbound_webhook:read")),
    container: Container = Depends(get_container),
) -> InboundWebhookDeliveryOut:
    row = await container.inbound_webhooks.get_delivery(tenant_id, webhook_id, delivery_id)
    return inbound_delivery_out(row)


# ------------------------------------------------------------------- intake
@router.post(
    "/inbound-webhooks/{webhook_id}/events",
    response_model=InboundWebhookDeliveryOut,
)
async def receive_inbound_webhook(
    webhook_id: UUID,
    request: Request,
    container: Container = Depends(get_container),
) -> Any:
    body = await request.body()
    row, duplicate = await container.inbound_webhooks.receive(
        webhook_id,
        method=request.method,
        path=request.url.path,
        timestamp=request.headers.get("x-iov-timestamp", ""),
        nonce=request.headers.get("x-iov-nonce", ""),
        signature=request.headers.get("x-iov-signature", ""),
        idempotency_key_header=request.headers.get("x-iov-idempotency-key", ""),
        body=body,
        source_ip=client_ip(request.client.host if request.client else ""),
    )
    return JSONResponse(
        status_code=200 if duplicate else 201,
        content=dump(inbound_delivery_out(row)),
    )
