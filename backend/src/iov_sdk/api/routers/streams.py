"""北向实时通道：WebSocket、SSE 与通道状态（gRPC 由独立端口提供）。

鉴权复用 JWT / AK/SK；过滤条件复用订阅 ``filter`` 语义；事件载荷与
Webhook/MQTT 一致，为 ``{"subscriptionId": "...", "event": {...}}``。
"""

from __future__ import annotations

import asyncio
import json
from typing import Any, AsyncIterator
from uuid import UUID

from fastapi import APIRouter, Depends, Request, WebSocket
from fastapi.responses import StreamingResponse

from iov_sdk.api.container import Container
from iov_sdk.api.deps import get_container, require_permission
from iov_sdk.kernel import Principal, iso, request_id_ctx, utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.auth import credentials_from
from iov_sdk.modules.iam.rbac import RBAC
from iov_sdk.modules.stream.channels import (
    ChannelSubscriber,
    filter_from_query,
    validate_filter,
)

router = APIRouter(prefix="/v1/streams", tags=["northbound-stream"])

_CLOSE_CODES = {401: 4401, 403: 4403, 429: 4429, 503: 1013}


def _error_payload(exc: AppError, request_id: str) -> dict[str, Any]:
    return {"type": "error", "error": exc.body(request_id)}


def _sse_frame(event: str, data: dict[str, Any], *, event_id: str | None = None) -> str:
    lines = []
    if event_id:
        lines.append(f"id: {event_id}")
    lines.append(f"event: {event}")
    lines.append("data: " + json.dumps(data, ensure_ascii=False, default=str))
    return "\n".join(lines) + "\n\n"


# ---------------------------------------------------------------------- status
@router.get("/status")
async def stream_status(
    _: Principal = Depends(require_permission("stream:read")),
    container: Container = Depends(get_container),
) -> dict[str, Any]:
    settings = container.settings
    grpc_server = container.grpc_server
    return {
        "channels": {
            "websocket": True,
            "sse": True,
            "grpc": bool(grpc_server and grpc_server.running),
        },
        "grpc": {
            "enabled": settings.northbound_grpc_enabled,
            "host": settings.northbound_grpc_host,
            "port": settings.northbound_grpc_port,
            "running": bool(grpc_server and grpc_server.running),
        },
        "streams": container.channel_hub.stats(),
        "heartbeatIntervalS": settings.northbound_stream_heartbeat_s,
        "queueSize": settings.northbound_stream_queue_size,
        "maxEventsPerS": settings.northbound_stream_max_events_per_s,
        "maxConnections": settings.northbound_stream_max_connections,
        "maxConnectionsPerTenant": settings.northbound_stream_max_connections_per_tenant,
        "replayBuffer": settings.northbound_stream_replay_buffer,
        "retryMs": settings.northbound_stream_retry_ms,
    }


# ------------------------------------------------------------------------- SSE
@router.get("/sse")
async def stream_sse(
    request: Request,
    container: Container = Depends(get_container),
) -> StreamingResponse:
    headers = {key.lower(): value for key, value in request.headers.items()}
    creds = credentials_from(headers, request.query_params)
    principal = await container.auth.authenticate(
        creds, method="GET", path=request.url.path
    )
    RBAC.require(principal, "stream:read")
    filter_ = filter_from_query(request.query_params)
    subscriber = await container.channel_hub.open_subscription(
        UUID(principal.tenant_id), filter_
    )
    last_event_id = (
        request.headers.get("last-event-id")
        or request.query_params.get("lastEventId")
        or request.query_params.get("last_event_id")
        or ""
    )
    request_id = uuid7()
    request_id_ctx.set(request_id)
    return StreamingResponse(
        _sse_events(container, subscriber, last_event_id, request_id),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


async def _sse_events(
    container: Container,
    subscriber: ChannelSubscriber,
    last_event_id: str,
    request_id: str,
) -> AsyncIterator[str]:
    settings = container.settings
    heartbeat_s = max(1.0, float(settings.northbound_stream_heartbeat_s))
    try:
        yield f"retry: {int(settings.northbound_stream_retry_ms)}\n\n"
        yield _sse_frame(
            "ready",
            {
                "subscriptionId": str(subscriber.subscription_id),
                "filter": subscriber.filter,
                "heartbeatIntervalS": heartbeat_s,
            },
        )
        if last_event_id:
            for item in await container.channel_hub.replay_after(subscriber, last_event_id):
                event_id = str((item.get("event") or {}).get("event_id") or "")
                yield _sse_frame("event", item, event_id=event_id or None)
        while True:
            try:
                item = await asyncio.wait_for(subscriber.queue.get(), timeout=heartbeat_s)
            except asyncio.TimeoutError:
                yield ": heartbeat\n\n"
                continue
            if subscriber.overflow:
                subscriber.overflow = False
                yield _sse_frame(
                    "error",
                    {
                        "type": "error",
                        "error": {
                            "code": ErrorCode.SCALE_BACKPRESSURE.value,
                            "message": "实时通道队列已满，请降低消费速率后重连",
                            "requestId": request_id,
                            "details": {"dropped": subscriber.dropped},
                        },
                    },
                )
                return
            event_id = str((item.get("event") or {}).get("event_id") or "")
            yield _sse_frame("event", item, event_id=event_id or None)
    except asyncio.CancelledError:
        raise
    finally:
        container.channel_hub.close_subscription(subscriber)


# -------------------------------------------------------------------- WebSocket
@router.websocket("/ws")
async def stream_ws(websocket: WebSocket) -> None:
    container: Container = websocket.app.state.container
    request_id = uuid7()
    request_id_ctx.set(request_id)
    headers = {key.lower(): value for key, value in websocket.headers.items()}
    creds = credentials_from(headers, websocket.query_params)
    await websocket.accept()
    try:
        principal = await container.auth.authenticate(
            creds, method="GET", path=websocket.url.path
        )
        RBAC.require(principal, "stream:read")
        filter_ = filter_from_query(websocket.query_params)
    except AppError as exc:
        await _ws_send(websocket, _error_payload(exc, request_id))
        await websocket.close(
            code=_CLOSE_CODES.get(exc.http_status, 1011),
            reason=exc.code,
        )
        return
    await _ws_session(websocket, container, principal, filter_, request_id)


async def _ws_send(websocket: WebSocket, payload: dict[str, Any]) -> None:
    await websocket.send_text(json.dumps(payload, ensure_ascii=False, default=str))


async def _ws_session(
    websocket: WebSocket,
    container: Container,
    principal: Principal,
    filter_: dict[str, Any],
    request_id: str,
) -> None:
    settings = container.settings
    hub = container.channel_hub
    heartbeat_s = max(1.0, float(settings.northbound_stream_heartbeat_s))
    try:
        subscriber: ChannelSubscriber | None = await hub.open_subscription(
            UUID(principal.tenant_id), filter_
        )
    except AppError as exc:
        await _ws_send(websocket, _error_payload(exc, request_id))
        await websocket.close(code=_CLOSE_CODES.get(exc.http_status, 1011), reason=exc.code)
        return
    assert subscriber is not None
    await _ws_send(
        websocket,
        {
            "type": "subscribed",
            "subscriptionId": str(subscriber.subscription_id),
            "filter": subscriber.filter,
            "heartbeatIntervalS": heartbeat_s,
        },
    )
    recv_task: asyncio.Task[str] | None = asyncio.create_task(websocket.receive_text())
    try:
        while True:
            queue_task: asyncio.Task[dict[str, Any]] | None = (
                asyncio.create_task(subscriber.queue.get()) if subscriber is not None else None
            )
            wait_set: set[asyncio.Task[Any]] = set()
            if queue_task is not None:
                wait_set.add(queue_task)
            if recv_task is not None:
                wait_set.add(recv_task)
            done, _ = await asyncio.wait(
                wait_set, timeout=heartbeat_s, return_when=asyncio.FIRST_COMPLETED
            )
            if not done:
                if queue_task is not None:
                    queue_task.cancel()
                await _ws_send(websocket, {"type": "heartbeat", "ts": iso(utcnow())})
                continue

            if recv_task is not None and recv_task in done:
                try:
                    raw = recv_task.result()
                except Exception:  # noqa: BLE001 - 收到关闭帧或连接异常，结束会话
                    if queue_task is not None:
                        queue_task.cancel()
                    break
                recv_task = asyncio.create_task(websocket.receive_text())
                action, new_subscriber = await _ws_handle_message(
                    websocket, container, principal, raw, request_id, subscriber
                )
                if action == "subscribe" and new_subscriber is not None:
                    if subscriber is not None:
                        hub.close_subscription(subscriber)
                    subscriber = new_subscriber
                elif action == "unsubscribe":
                    if subscriber is not None:
                        hub.close_subscription(subscriber)
                    subscriber = None
                if queue_task is not None and not queue_task.done():
                    queue_task.cancel()

            if queue_task is not None and queue_task in done and subscriber is not None:
                item = queue_task.result()
                if subscriber.overflow:
                    subscriber.overflow = False
                    await _ws_send(
                        websocket,
                        {
                            "type": "error",
                            "error": {
                                "code": ErrorCode.SCALE_BACKPRESSURE.value,
                                "message": "实时通道队列已满，请降低消费速率后重连",
                                "requestId": request_id,
                                "details": {"dropped": subscriber.dropped},
                            },
                        },
                    )
                    break
                await _ws_send(websocket, {"type": "event", **item})
            elif queue_task is not None and not queue_task.done():
                queue_task.cancel()
    finally:
        if recv_task is not None:
            recv_task.cancel()
        if subscriber is not None:
            hub.close_subscription(subscriber)


async def _ws_handle_message(
    websocket: WebSocket,
    container: Container,
    principal: Principal,
    raw: str,
    request_id: str,
    subscriber: ChannelSubscriber | None,
) -> tuple[str, ChannelSubscriber | None]:
    try:
        message = json.loads(raw)
        if not isinstance(message, dict):
            raise ValueError("消息必须是 JSON 对象")
    except (json.JSONDecodeError, ValueError):
        await _ws_send(
            websocket,
            {
                "type": "error",
                "error": {
                    "code": ErrorCode.INVALID_ARGUMENT.value,
                    "message": "消息必须是 JSON 对象",
                    "requestId": request_id,
                    "details": {},
                },
            },
        )
        return "none", None
    action = str(message.get("type") or message.get("action") or "").lower()
    if action == "ping":
        await _ws_send(websocket, {"type": "pong", "ts": message.get("ts")})
        return "none", None
    if action == "unsubscribe":
        await _ws_send(websocket, {"type": "unsubscribed"})
        return "unsubscribe", None
    if action == "subscribe":
        try:
            filter_ = validate_filter(message.get("filter") or {})
            new_subscriber = await container.channel_hub.open_subscription(
                UUID(principal.tenant_id), filter_
            )
        except AppError as exc:
            await _ws_send(websocket, _error_payload(exc, request_id))
            return "none", None
        await _ws_send(
            websocket,
            {
                "type": "subscribed",
                "subscriptionId": str(new_subscriber.subscription_id),
                "filter": filter_,
                "heartbeatIntervalS": container.settings.northbound_stream_heartbeat_s,
            },
        )
        return "subscribe", new_subscriber
    await _ws_send(
        websocket,
        {
            "type": "error",
            "error": {
                "code": ErrorCode.INVALID_ARGUMENT.value,
                "message": "未知消息类型",
                "requestId": request_id,
                "details": {"type": action},
            },
        },
    )
    return "none", None
