"""设备回执接入 API（《05》§1.7/§2.2）。

两条入口共用同一回执合并逻辑：

- ``POST /v1/device-access/command-replies``：设备/网关用 mTLS 客户端证书上报，
  设备身份来自证书，回执只能推进本设备指令；
- ``POST /v1/devices/{deviceId}/commands/{commandId}/replies``：运营/网关服务用
  JWT 或 AK-SK 上报，需要 ``command:reply`` 权限。

回执按 ``commandId`` 或租户内唯一 ``idempotencyKey`` 关联；乱序按状态优先级合并，
终态不可变，迟到回执只记录 ``late_reply``。
"""

from __future__ import annotations

from typing import Any
from uuid import UUID

from fastapi import APIRouter, Depends

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, require_permission, tenant_scope
from iov_sdk.api.routers.device_access import require_device_mtls
from iov_sdk.api.serializers import command_reply_out
from iov_sdk.contracts.runtime import CommandReply, CommandReplyOut
from iov_sdk.kernel import Principal
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.device_access import DevicePrincipal

router = APIRouter(prefix="/v1", tags=["command-reply"])

_MISSING_IDENTIFIER = "必须提供 commandId 或 idempotencyKey"


@router.post("/device-access/command-replies", response_model=CommandReplyOut)
async def submit_device_command_reply(
    payload: CommandReply,
    principal: DevicePrincipal = Depends(require_device_mtls),
    container: Container = Depends(get_container),
) -> CommandReplyOut:
    if payload.command_id is None and not payload.idempotency_key:
        raise AppError(ErrorCode.CMD_REPLY_INVALID, _MISSING_IDENTIFIER)
    result = await container.command.apply_device_reply(
        principal.tenant_id,
        principal.device_id,
        command_id=payload.command_id,
        idempotency_key=payload.idempotency_key,
        reply_state=payload.state.value,
        error=payload.error,
        device_ts=payload.device_ts,
        reply_id=payload.reply_id,
        actor=f"device:{principal.device_id}",
    )
    return command_reply_out(
        result["command"],
        reply_state=payload.state.value,
        late_reply=bool(result["late"]),
        duplicate=bool(result["duplicate"]),
        received_at=result["received_at"],
    )


@router.post(
    "/devices/{device_id}/commands/{command_id}/replies",
    response_model=CommandReplyOut,
)
async def submit_command_reply(
    device_id: UUID,
    command_id: UUID,
    payload: CommandReply,
    tenant_id: UUID = Depends(tenant_scope),
    principal: Principal = Depends(require_permission("command:reply")),
    container: Container = Depends(get_container),
) -> Any:
    if payload.command_id is not None and payload.command_id != command_id:
        raise AppError(
            ErrorCode.CMD_REPLY_INVALID,
            "路径 commandId 与请求体不一致",
            details={"pathCommandId": str(command_id), "bodyCommandId": str(payload.command_id)},
        )
    result = await container.command.apply_device_reply(
        tenant_id,
        device_id,
        command_id=command_id,
        idempotency_key=payload.idempotency_key,
        reply_state=payload.state.value,
        error=payload.error,
        device_ts=payload.device_ts,
        reply_id=payload.reply_id,
        actor=principal.subject,
    )
    return command_reply_out(
        result["command"],
        reply_state=payload.state.value,
        late_reply=bool(result["late"]),
        duplicate=bool(result["duplicate"]),
        received_at=result["received_at"],
    )
