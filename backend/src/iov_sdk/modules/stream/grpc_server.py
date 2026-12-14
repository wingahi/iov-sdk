"""北向 gRPC 服务端入口：JSON-over-gRPC，复用 JWT/AK/SK 与订阅 filter。

为避免引入 proto 代码生成，服务使用通用 RPC handler，请求/响应均为 UTF-8
JSON 字节。方法路径：

- ``/iov.northbound.v1.NorthboundService/Ping``：鉴权与通道健康检查；
- ``/iov.northbound.v1.NorthboundService/StreamEvents``：服务端流式事件。

鉴权凭据放在 gRPC metadata：``authorization: Bearer <jwt>``，或
``x-access-key``/``x-signature``/``x-timestamp``/``x-nonce``。AK/SK 签名串
按 ``POST\\n/v1/streams/grpc\\n...`` 与空 body 计算。
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any, AsyncIterator
from uuid import UUID

import grpc

from iov_sdk.kernel import iso, request_id_ctx, utcnow, uuid7
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.iam.auth import RequestAuthenticator, credentials_from
from iov_sdk.modules.iam.rbac import RBAC
from iov_sdk.modules.stream.channels import (
    NorthboundChannelHub,
    validate_filter,
)
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.northbound.grpc")

SERVICE_NAME = "iov.northbound.v1.NorthboundService"
SIGN_PATH = "/v1/streams/grpc"
_GRPC_MAX_MESSAGE_BYTES = 4 * 1024 * 1024

_STATUS_MAP = {
    400: grpc.StatusCode.INVALID_ARGUMENT,
    401: grpc.StatusCode.UNAUTHENTICATED,
    403: grpc.StatusCode.PERMISSION_DENIED,
    404: grpc.StatusCode.NOT_FOUND,
    409: grpc.StatusCode.FAILED_PRECONDITION,
    413: grpc.StatusCode.RESOURCE_EXHAUSTED,
    422: grpc.StatusCode.INVALID_ARGUMENT,
    429: grpc.StatusCode.RESOURCE_EXHAUSTED,
    502: grpc.StatusCode.UNAVAILABLE,
    503: grpc.StatusCode.UNAVAILABLE,
    504: grpc.StatusCode.DEADLINE_EXCEEDED,
}


def _decode(payload: bytes) -> dict[str, Any]:
    if not payload:
        return {}
    try:
        data = json.loads(payload.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError("gRPC 请求必须是 UTF-8 JSON") from exc
    if not isinstance(data, dict):
        raise ValueError("gRPC 请求必须是 JSON 对象")
    return data


def _encode(data: dict[str, Any]) -> bytes:
    return json.dumps(data, ensure_ascii=False, default=str).encode("utf-8")


class NorthboundGrpcServer:
    def __init__(
        self,
        settings: Settings,
        auth: RequestAuthenticator,
        hub: NorthboundChannelHub,
    ) -> None:
        self._settings = settings
        self._auth = auth
        self._hub = hub
        self._server: grpc.aio.Server | None = None
        self._bound_port = 0

    @property
    def running(self) -> bool:
        return self._server is not None and self._bound_port > 0

    @property
    def port(self) -> int:
        return self._bound_port

    async def start(self) -> None:
        if self._server is not None:
            return
        server = grpc.aio.server(
            options=(
                ("grpc.max_send_message_length", _GRPC_MAX_MESSAGE_BYTES),
                ("grpc.max_receive_message_length", _GRPC_MAX_MESSAGE_BYTES),
                ("grpc.max_concurrent_streams", self._settings.northbound_grpc_max_connections),
            )
        )
        generic = grpc.method_handlers_generic_handler(
            SERVICE_NAME,
            {
                "Ping": grpc.unary_unary_rpc_method_handler(
                    self._ping,
                    request_deserializer=_decode,
                    response_serializer=_encode,
                ),
                "StreamEvents": grpc.unary_stream_rpc_method_handler(
                    self._stream_events,
                    request_deserializer=_decode,
                    response_serializer=_encode,
                ),
            },
        )
        server.add_generic_rpc_handlers((generic,))
        address = f"{self._settings.northbound_grpc_host}:{self._settings.northbound_grpc_port}"
        bound = server.add_insecure_port(address)
        if bound <= 0:
            raise RuntimeError(f"北向 gRPC 端口绑定失败: {address}")
        await server.start()
        self._server = server
        self._bound_port = bound
        logger.info("北向 gRPC 已启动 address=%s", address)

    async def stop(self) -> None:
        server = self._server
        self._server = None
        self._bound_port = 0
        if server is not None:
            await server.stop(self._settings.northbound_grpc_shutdown_grace_s)

    async def _authenticate(self, context: grpc.aio.ServicerContext) -> Any:
        metadata = {str(key).lower(): str(value) for key, value in context.invocation_metadata()}
        creds = credentials_from(metadata, {})
        principal = await self._auth.authenticate(
            creds,
            method="POST",
            path=SIGN_PATH,
            body=b"",
        )
        RBAC.require(principal, "stream:read")
        return principal

    async def _ping(
        self, request: dict[str, Any], context: grpc.aio.ServicerContext
    ) -> dict[str, Any]:
        request_id = request.get("requestId") or uuid7()
        request_id_ctx.set(str(request_id))
        try:
            await self._authenticate(context)
        except AppError as exc:
            await self._abort(context, exc)
        return {
            "status": "ok",
            "service": SERVICE_NAME,
            "requestId": str(request_id),
            "serverTime": iso(utcnow()),
            "heartbeatIntervalS": self._settings.northbound_stream_heartbeat_s,
        }

    async def _stream_events(
        self, request: dict[str, Any], context: grpc.aio.ServicerContext
    ) -> AsyncIterator[dict[str, Any]]:
        payload = request or {}
        request_id = str(payload.get("requestId") or uuid7())
        request_id_ctx.set(request_id)
        try:
            principal = await self._authenticate(context)
            filter_ = validate_filter(payload.get("filter") or {})
            subscriber = await self._hub.open_subscription(
                UUID(principal.tenant_id), filter_
            )
        except AppError as exc:
            await self._abort(context, exc)

        heartbeat_s = max(1.0, float(self._settings.northbound_stream_heartbeat_s))
        try:
            yield {
                "type": "ready",
                "subscriptionId": str(subscriber.subscription_id),
                "filter": subscriber.filter,
                "heartbeatIntervalS": heartbeat_s,
            }
            last_event_id = str(payload.get("lastEventId") or "")
            if last_event_id:
                for item in await self._hub.replay_after(subscriber, last_event_id):
                    yield {"type": "event", **item}
            while True:
                try:
                    item = await asyncio.wait_for(subscriber.queue.get(), timeout=heartbeat_s)
                except asyncio.TimeoutError:
                    yield {"type": "heartbeat", "ts": iso(utcnow())}
                    continue
                if subscriber.overflow:
                    subscriber.overflow = False
                    yield {
                        "type": "error",
                        "error": {
                            "code": ErrorCode.SCALE_BACKPRESSURE.value,
                            "message": "实时通道队列已满，请降低消费速率后重连",
                            "requestId": request_id,
                            "details": {"dropped": subscriber.dropped},
                        },
                    }
                    return
                yield {"type": "event", **item}
        finally:
            self._hub.close_subscription(subscriber)

    async def _abort(
        self, context: grpc.aio.ServicerContext, exc: AppError
    ) -> None:
        context.set_trailing_metadata((("x-error-code", exc.code),))
        await context.abort(
            _STATUS_MAP.get(exc.http_status, grpc.StatusCode.INTERNAL),
            json.dumps(
                exc.body(request_id_ctx.get() or ""),
                ensure_ascii=False,
            ),
        )
