"""设备直连接入 API：HTTP 上报、MQTT 鉴权/ACL 钩子与接入统计。"""

from __future__ import annotations

import json
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends, Request
from fastapi.encoders import jsonable_encoder
from pydantic import ValidationError

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, require_permission
from iov_sdk.contracts.ingest import (
    IngestItemOut,
    IngestMessage,
    IngestResultOut,
    IngestStatsOut,
    MqttHookOut,
    RawConsumerStatusOut,
    RawConsumerSwitchOut,
    TenantConsumptionPolicyIn,
    TenantConsumptionPolicyOut,
)
from iov_sdk.kernel import Principal, Role, utcnow
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.ingest import (
    event_id_from_idempotency_key,
    parse_mqtt_username,
)
from iov_sdk.modules.stream.consumption import POLICY_MODES
from iov_sdk.modules.tenant_service import TenantService

router = APIRouter(prefix="/v1", tags=["ingest"])


# ------------------------------------------------------------------- HTTP
@router.post("/ingest/http/messages", response_model=IngestResultOut, status_code=202)
async def ingest_http_messages(
    request: Request, container: Container = Depends(get_container)
) -> IngestResultOut:
    raw = await request.body()
    if len(raw) > container.settings.ingest_max_body_bytes:
        raise AppError(
            ErrorCode.EVT_PAYLOAD_TOO_LARGE,
            "上报报文超过大小上限",
            details={"maxBytes": container.settings.ingest_max_body_bytes, "actual": len(raw)},
        )
    try:
        body = json.loads(raw.decode("utf-8")) if raw else None
    except (json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise AppError(ErrorCode.INVALID_ARGUMENT, "请求体必须是 JSON") from exc

    device_key = request.headers.get("x-device-key", "").strip()
    secret = request.headers.get("x-device-secret", "").strip()
    if not device_key or not secret:
        raise AppError(
            ErrorCode.AUTH_INVALID_TOKEN,
            "缺少设备凭据",
            details={"reason": "device_credentials_missing"},
        )
    tenant_id = _tenant_header(request)
    principal = await container.ingest.authenticate(device_key, secret, tenant_id)

    messages = _parse_http_messages(body, container.settings.ingest_max_batch)
    if len(messages) == 1 and messages[0].event_id is None:
        idempotency_key = request.headers.get("idempotency-key", "").strip()
        if idempotency_key:
            messages[0] = messages[0].model_copy(
                update={
                    "event_id": event_id_from_idempotency_key(
                        principal.tenant_id, principal.device_id, idempotency_key
                    )
                }
            )
    outcome = await container.ingest.accept_http(principal, messages)
    return IngestResultOut(
        accepted=outcome.accepted,
        duplicates=outcome.duplicates,
        channel="http",
        items=[
            IngestItemOut(index=index, event_id=event_id, status=status)
            for index, (event_id, status) in enumerate(outcome.items)
        ],
        server_time=utcnow(),
    )


# ------------------------------------------------------------------- MQTT
@router.post("/ingest/mqtt/auth", response_model=MqttHookOut)
async def mqtt_auth(
    request: Request, container: Container = Depends(get_container)
) -> MqttHookOut:
    """EMQX HTTP 鉴权钩子；用户名格式 ``{tenantId}:{deviceKey}``。"""
    await _assert_internal_token(request, container)
    body = await _hook_payload(request)
    username = str(body.get("username") or "")
    password = str(body.get("password") or "")
    settings = container.settings
    if username == settings.mqtt_bridge_username:
        allowed = bool(settings.mqtt_bridge_password) and password == settings.mqtt_bridge_password
        return MqttHookOut(result="allow" if allowed else "deny", is_superuser=allowed)
    tenant_id, device_key = parse_mqtt_username(username)
    if tenant_id is None or not device_key or not password:
        return MqttHookOut(result="deny")
    try:
        await container.ingest.authenticate(device_key, password, tenant_id)
    except AppError:
        return MqttHookOut(result="deny")
    return MqttHookOut(result="allow")


@router.post("/ingest/mqtt/acl", response_model=MqttHookOut)
async def mqtt_acl(
    request: Request, container: Container = Depends(get_container)
) -> MqttHookOut:
    """EMQX HTTP ACL 钩子：设备只允许发布到自己的 up/event 主题。"""
    await _assert_internal_token(request, container)
    body = await _hook_payload(request)
    username = str(body.get("username") or "")
    topic = str(body.get("topic") or "")
    action = str(body.get("action") or "")
    if username == container.settings.mqtt_bridge_username:
        return MqttHookOut(result="allow", is_superuser=True)
    if action != "publish":
        return MqttHookOut(result="deny")
    allowed = await container.ingest.assert_topic_allowed(username, topic)
    return MqttHookOut(result="allow" if allowed else "deny")


# --------------------------------------------------------------- consumption
@router.get("/ingest/consumer", response_model=RawConsumerStatusOut)
async def raw_consumer_status(
    _: Principal = Depends(require_permission("ingest:policy:read")),
    container: Container = Depends(get_container),
) -> RawConsumerStatusOut:
    """查询原始报文消费开关与运行态（就绪、lag、速率、错误率）。"""
    return RawConsumerStatusOut(**container.raw_consumer.status())


@router.post("/ingest/consumer/start", response_model=RawConsumerSwitchOut)
async def raw_consumer_start(
    principal: Principal = Depends(require_permission("ingest:control")),
    container: Container = Depends(get_container),
) -> RawConsumerSwitchOut:
    """开启原始报文消费；重复调用幂等。"""
    changed = await container.raw_consumer.start(actor=principal.subject)
    await _audit_consumer(container, principal, "ingest.consumer.start", changed)
    return RawConsumerSwitchOut(
        changed=changed, status=RawConsumerStatusOut(**container.raw_consumer.status())
    )


@router.post("/ingest/consumer/stop", response_model=RawConsumerSwitchOut)
async def raw_consumer_stop(
    principal: Principal = Depends(require_permission("ingest:control")),
    container: Container = Depends(get_container),
) -> RawConsumerSwitchOut:
    """停止原始报文消费；重复调用幂等。"""
    changed = await container.raw_consumer.stop(actor=principal.subject)
    await _audit_consumer(container, principal, "ingest.consumer.stop", changed)
    return RawConsumerSwitchOut(
        changed=changed, status=RawConsumerStatusOut(**container.raw_consumer.status())
    )


@router.get(
    "/ingest/tenants/{tenant_id}/policy", response_model=TenantConsumptionPolicyOut
)
async def get_tenant_consumption_policy(
    tenant_id: UUID,
    principal: Principal = Depends(require_permission("ingest:policy:read")),
    container: Container = Depends(get_container),
) -> TenantConsumptionPolicyOut:
    _assert_tenant_access(principal, tenant_id)
    row = await container.raw_policy.get(tenant_id)
    return TenantConsumptionPolicyOut(
        tenant_id=tenant_id,
        mode=row.get("mode") or "consume",
        updated_by=row.get("updated_by") or "",
        updated_at=row.get("updated_at"),
    )


@router.put(
    "/ingest/tenants/{tenant_id}/policy", response_model=TenantConsumptionPolicyOut
)
async def put_tenant_consumption_policy(
    tenant_id: UUID,
    payload: TenantConsumptionPolicyIn,
    principal: Principal = Depends(require_permission("ingest:policy:write")),
    container: Container = Depends(get_container),
) -> TenantConsumptionPolicyOut:
    """设置租户消费模式：consume 完整消费 / retain 仅留存 / skip 跳过。"""
    if payload.mode not in POLICY_MODES:
        raise AppError(
            ErrorCode.EVT_SCHEMA_INVALID,
            "未知消费模式",
            details={"mode": payload.mode, "allowed": sorted(POLICY_MODES)},
        )
    _assert_tenant_access(principal, tenant_id)
    row = await container.raw_policy.set_mode(
        tenant_id, mode=payload.mode, actor=principal.subject
    )
    await container.audit_repo.append(
        tenant_id,
        actor=principal.subject,
        action="ingest.policy.update",
        target=f"ingest/tenant/{tenant_id}",
        result="SUCCESS",
        security_critical=False,
        after={"mode": payload.mode},
    )
    return TenantConsumptionPolicyOut(
        tenant_id=tenant_id,
        mode=row.get("mode") or payload.mode,
        updated_by=row.get("updated_by") or "",
        updated_at=row.get("updated_at"),
    )


# ------------------------------------------------------------------ stats
@router.get("/ingest/stats", response_model=IngestStatsOut)
async def ingest_stats(
    _: Principal = Depends(require_permission("health:read")),
    container: Container = Depends(get_container),
) -> IngestStatsOut:
    return IngestStatsOut(
        **container.ingest.stats(
            mqtt_enabled=container.settings.mqtt_enabled,
            mqtt_connected=container.mqtt_bridge.connected,
            mqtt_dropped=container.mqtt_bridge.dropped,
        )
    )


# ----------------------------------------------------------------- helpers
def _tenant_header(request: Request) -> UUID | None:
    raw = request.headers.get("x-tenant-id", "").strip()
    if not raw:
        return None
    try:
        return UUID(raw)
    except ValueError as exc:
        raise AppError(ErrorCode.INVALID_ARGUMENT, "X-Tenant-Id 非法") from exc


def _parse_http_messages(body: Any, max_batch: int) -> list[IngestMessage]:
    if not isinstance(body, dict):
        raise AppError(ErrorCode.EVT_SCHEMA_INVALID, "请求体必须是 JSON 对象")
    raw_items: Any = body["messages"] if "messages" in body else body
    if "messages" in body and not isinstance(raw_items, list):
        raise AppError(ErrorCode.EVT_SCHEMA_INVALID, "messages 必须是数组")
    items = raw_items if isinstance(raw_items, list) else [raw_items]
    if not items:
        raise AppError(ErrorCode.EVT_SCHEMA_INVALID, "messages 不能为空")
    if len(items) > max_batch:
        raise AppError(
            ErrorCode.EVT_SCHEMA_INVALID,
            "单次上报条数超限",
            details={"maxBatch": max_batch, "actual": len(items)},
        )
    try:
        return [IngestMessage.model_validate(item) for item in items]
    except ValidationError as exc:
        raise AppError(
            ErrorCode.EVT_SCHEMA_INVALID,
            "报文字段校验失败",
            details={"errors": jsonable_encoder(exc.errors(include_url=False))},
        ) from exc


async def _hook_payload(request: Request) -> dict[str, Any]:
    content_type = request.headers.get("content-type", "").lower()
    try:
        if "application/json" in content_type:
            data = await request.json()
            return data if isinstance(data, dict) else {}
        form = await request.form()
        return {str(key): str(value) for key, value in form.items()}
    except (json.JSONDecodeError, UnicodeDecodeError, ValueError):
        return {}


async def _assert_internal_token(request: Request, container: Container) -> None:
    token = container.settings.ingest_internal_token
    if token and request.headers.get("x-ingest-token", "") != token:
        raise AppError(
            ErrorCode.AUTH_INVALID_TOKEN,
            "内部接入钩子令牌无效",
            details={"reason": "internal_token_mismatch"},
        )


def _assert_tenant_access(principal: Principal, tenant_id: UUID) -> None:
    if Role.PLATFORM_ADMIN in principal.roles or Role.PLATFORM_OPS in principal.roles:
        return
    TenantService.enforce_isolation(principal.tenant_id, str(tenant_id))


async def _audit_consumer(
    container: Container, principal: Principal, action: str, changed: bool
) -> None:
    try:
        tenant_id = UUID(principal.tenant_id)
    except ValueError:
        tenant_id = UUID(int=0)
    await container.audit_repo.append(
        tenant_id,
        actor=principal.subject,
        action=action,
        target="ingest/consumer",
        result="SUCCESS",
        security_critical=False,
        after={"changed": changed},
    )
