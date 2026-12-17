"""运行时 API：指令、属性、服务调用、事件、告警与订阅（§4.3）。"""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Query, Response
from fastapi.responses import JSONResponse

from iov_sdk.api.container import Container
from iov_sdk.api.deps import (
    get_container,
    limit_param,
    require_permission,
    tenant_scope,
)
from iov_sdk.api.serializers import (
    alarm_out,
    command_out,
    dlq_entry_out,
    dump,
    event_out,
    subscription_out,
    to_model,
)
from iov_sdk.contracts.common import Page
from iov_sdk.contracts.governance import SubscriptionCreate, SubscriptionOut
from iov_sdk.contracts.runtime import (
    AlarmListOut,
    AlarmPatch,
    CommandAttemptOut,
    CommandCreate,
    CommandOut,
    CommandReplyDetailOut,
    CommandReplyRecordOut,
    DlqEntryOut,
    DlqListOut,
    DlqReplayBatchOut,
    DlqReplayBatchRequest,
    DlqReplayOut,
    EventListOut,
    PropertyReadOut,
    PropertyWriteRequest,
    ServiceCallRequest,
)
from iov_sdk.kernel import Principal
from iov_sdk.kernel.errors import AppError, ErrorCode

router = APIRouter(prefix="/v1", tags=["runtime"])


# ---------------------------------------------------------------- commands
@router.post("/devices/{device_id}/commands", response_model=CommandOut)
async def create_command(
    device_id: UUID,
    payload: CommandCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("command:send")),
    container: Container = Depends(get_container),
) -> Any:
    row, created = await container.command.create(
        tenant_id,
        device_id,
        service=payload.service,
        params=payload.params,
        timeout_ms=payload.timeout_ms,
        idempotency_key=payload.idempotency_key,
        actor=principal.subject,
    )
    return JSONResponse(status_code=201 if created else 200, content=dump(command_out(row)))


@router.get("/devices/{device_id}/commands", response_model=Page[CommandOut])
async def list_commands(
    device_id: UUID,
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("command:read")),
    container: Container = Depends(get_container),
) -> Page[CommandOut]:
    rows, next_cursor = await container.command.list_for_device(tenant_id, device_id, cursor, limit_param(limit))
    return Page[CommandOut](items=[command_out(row) for row in rows], next_cursor=next_cursor)


@router.get("/commands/{command_id}", response_model=CommandOut)
async def get_command(
    command_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("command:read")),
    container: Container = Depends(get_container),
) -> CommandOut:
    return command_out(await container.command.get(tenant_id, command_id))


@router.get("/commands/{command_id}/replies", response_model=CommandReplyDetailOut)
async def get_command_replies(
    command_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("command:read")),
    container: Container = Depends(get_container),
) -> CommandReplyDetailOut:
    """命令回执独立详情：指令终态、回执原文与终态合并过程。"""
    detail = await container.command.reply_detail(tenant_id, command_id)
    return CommandReplyDetailOut(
        command=command_out(detail["command"]),
        replies=[to_model(CommandReplyRecordOut, row) for row in detail["replies"]],
        attempts=[to_model(CommandAttemptOut, row) for row in detail["attempts"]],
    )


@router.post("/devices/{device_id}/commands/{command_id}/cancel", response_model=CommandOut)
async def cancel_command(
    device_id: UUID,
    command_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("command:cancel")),
    container: Container = Depends(get_container),
) -> CommandOut:
    return command_out(await container.command.cancel(tenant_id, device_id, command_id, actor=principal.subject))


# --------------------------------------------------------------- properties
@router.get("/devices/{device_id}/properties", response_model=PropertyReadOut)
async def read_properties(
    device_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("property:read")),
    container: Container = Depends(get_container),
) -> PropertyReadOut:
    device = await container.registry.get_device(tenant_id, device_id)
    now = datetime.now(UTC)
    result = await container.data.query_events(
        tenant_id,
        device_ids=[device_id],
        event_type="telemetry",
        from_time=now - timedelta(days=1),
        to_time=now,
        limit=1,
        roles=set(principal.roles),
    )
    items = result["items"]
    if not items:
        return PropertyReadOut(
            device_id=device_id,
            values={},
            epoch=int(device.get("epoch", 0)),
            model_version=None,
        )
    latest = items[0]
    return PropertyReadOut(
        device_id=device_id,
        values=latest.get("payload") or {},
        epoch=int(device.get("epoch", 0)),
        model_version=latest.get("model_version"),
    )


@router.put("/devices/{device_id}/properties", response_model=CommandOut)
async def write_properties(
    device_id: UUID,
    payload: PropertyWriteRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("property:write")),
    container: Container = Depends(get_container),
) -> CommandOut:
    row, _ = await container.command.create(
        tenant_id,
        device_id,
        service="write_properties",
        params=payload.values,
        timeout_ms=container.settings.command_timeout_s * 1000,
        idempotency_key=payload.idempotency_key,
        actor=principal.subject,
    )
    return command_out(row)


@router.post("/devices/{device_id}/services/{service_key}", response_model=CommandOut)
async def call_service(
    device_id: UUID,
    service_key: str,
    payload: ServiceCallRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("service:call")),
    container: Container = Depends(get_container),
) -> CommandOut:
    row, _ = await container.command.create(
        tenant_id,
        device_id,
        service=service_key,
        params=payload.params,
        timeout_ms=payload.timeout_ms,
        idempotency_key=payload.idempotency_key,
        actor=principal.subject,
    )
    return command_out(row)


# ------------------------------------------------------------------- events
@router.get("/devices/{device_id}/events", response_model=EventListOut)
async def list_events(
    device_id: UUID,
    event_type: str | None = Query(default=None, alias="eventType"),
    from_time: datetime | None = Query(default=None, alias="from"),
    to_time: datetime | None = Query(default=None, alias="to"),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("event:read")),
    container: Container = Depends(get_container),
) -> EventListOut:
    now = datetime.now(UTC)
    result = await container.data.query_events(
        tenant_id,
        device_ids=[device_id],
        event_type=event_type,
        from_time=from_time or now - timedelta(days=1),
        to_time=to_time or now,
        limit=limit_param(limit),
        roles=set(principal.roles),
    )
    return EventListOut(
        items=[event_out(row) for row in result["items"]],
        partial=bool(result["partial"]),
        uncovered_cells=result["uncovered_cells"],
    )


# ------------------------------------------------------------------- alarms
@router.get("/alarms", response_model=AlarmListOut)
async def list_alarms(
    device_id: UUID | None = Query(default=None, alias="deviceId"),
    state: str | None = Query(default=None),
    level: str | None = Query(default=None),
    from_time: datetime | None = Query(default=None, alias="from"),
    to_time: datetime | None = Query(default=None, alias="to"),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("alarm:read")),
    container: Container = Depends(get_container),
) -> AlarmListOut:
    now = datetime.now(UTC)
    result = await container.data.query_alarms(
        tenant_id,
        device_ids=[device_id] if device_id else [],
        state=state,
        level=level,
        from_time=from_time or now - timedelta(days=7),
        to_time=to_time or now,
        limit=limit_param(limit),
        roles=set(principal.roles),
    )
    return AlarmListOut(items=[alarm_out(row) for row in result["items"]])


@router.patch("/alarms/{alarm_id}")
async def patch_alarm(
    alarm_id: UUID,
    payload: AlarmPatch,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("alarm:write")),
    container: Container = Depends(get_container),
) -> Any:
    row = await container.events.patch_alarm(
        tenant_id,
        alarm_id,
        action=payload.action,
        reason=payload.reason,
        until=payload.until,
        actor=principal.subject,
    )
    return dump(alarm_out(row))


@router.patch("/alarms")
async def patch_alarm_by_query(
    payload: AlarmPatch,
    alarm_id: UUID = Query(alias="alarmId"),
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("alarm:write")),
    container: Container = Depends(get_container),
) -> Any:
    row = await container.events.patch_alarm(
        tenant_id,
        alarm_id,
        action=payload.action,
        reason=payload.reason,
        until=payload.until,
        actor=principal.subject,
    )
    return dump(alarm_out(row))


# -------------------------------------------------------------------- dlq
@router.get("/event-dlq", response_model=DlqListOut)
async def list_event_dlq(
    status: str | None = Query(default=None),
    reason: str | None = Query(default=None),
    device_id: UUID | None = Query(default=None, alias="deviceId"),
    subscription_id: UUID | None = Query(default=None, alias="subscriptionId"),
    from_time: datetime | None = Query(default=None, alias="from"),
    to_time: datetime | None = Query(default=None, alias="to"),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None),
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("event_dlq:read")),
    container: Container = Depends(get_container),
) -> DlqListOut:
    rows, next_cursor = await container.events.list_dlq(
        tenant_id,
        status=status,
        reason=reason,
        device_id=device_id,
        subscription_id=subscription_id,
        from_time=from_time,
        to_time=to_time,
        cursor=cursor,
        limit=limit_param(limit),
    )
    return DlqListOut(items=[dlq_entry_out(row) for row in rows], next_cursor=next_cursor)


@router.get("/event-dlq/{dlq_id}", response_model=DlqEntryOut)
async def get_event_dlq(
    dlq_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("event_dlq:read")),
    container: Container = Depends(get_container),
) -> DlqEntryOut:
    row = await container.events.get_dlq(tenant_id, dlq_id)
    if row is None:
        raise AppError(ErrorCode.DLQ_NOT_FOUND, "死信记录不存在", details={"dlqId": str(dlq_id)})
    return dlq_entry_out(row)


@router.post("/event-dlq/{dlq_id}/replay", response_model=DlqReplayOut)
async def replay_event_dlq(
    dlq_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("event_dlq:replay")),
    container: Container = Depends(get_container),
) -> DlqReplayOut:
    row, duplicate = await container.events.replay_dlq(tenant_id, dlq_id, actor=principal.subject)
    entry = dlq_entry_out(row)
    return DlqReplayOut(
        dlq_id=entry.dlq_id,
        status=entry.status,
        duplicate=duplicate,
        subscription_id=entry.subscription_id,
        event_id=entry.event_id,
        replayed_at=entry.replayed_at,
    )


@router.post("/event-dlq/replay", response_model=DlqReplayBatchOut)
async def replay_event_dlq_batch(
    payload: DlqReplayBatchRequest,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("event_dlq:replay")),
    container: Container = Depends(get_container),
) -> DlqReplayBatchOut:
    result = await container.events.replay_dlq_batch(tenant_id, payload.dlq_ids, actor=principal.subject)
    return DlqReplayBatchOut(**result)


# -------------------------------------------------------------- subscriptions
@router.post("/subscriptions", response_model=SubscriptionOut, status_code=201)
async def create_subscription(
    payload: SubscriptionCreate,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("subscription:write")),
    container: Container = Depends(get_container),
) -> SubscriptionOut:
    row = await container.events.create_subscription(
        tenant_id,
        payload.filter.model_dump(by_alias=True),
        payload.target.model_dump(by_alias=True),
        actor=principal.subject,
    )
    return subscription_out(row)


@router.get("/subscriptions", response_model=Page[SubscriptionOut])
async def list_subscriptions(
    tenant_id: UUID = Depends(tenant_scope),
    _: Principal = Depends(require_permission("subscription:read")),
    container: Container = Depends(get_container),
) -> Page[SubscriptionOut]:
    rows = await container.events.list_subscriptions(tenant_id)
    return Page[SubscriptionOut](items=[subscription_out(row) for row in rows], next_cursor=None)


@router.delete("/subscriptions/{subscription_id}", status_code=204)
async def delete_subscription(
    subscription_id: UUID,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("subscription:write")),
    container: Container = Depends(get_container),
) -> Response:
    await container.events.delete_subscription(tenant_id, subscription_id, actor=principal.subject)
    return Response(status_code=204)
