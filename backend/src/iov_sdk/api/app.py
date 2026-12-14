"""FastAPI 应用装配：上下文、错误、路由与生命周期。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request

from iov_sdk.api.container import build_container
from iov_sdk.api.errors import register_error_handlers
from iov_sdk.api.routers import (
    admin,
    catalog,
    certificates,
    command_reply,
    credentials,
    device_access,
    edge,
    gateway,
    governance,
    inbound,
    ingest,
    runtime,
    streams,
    system,
)
from iov_sdk.kernel import request_id_ctx, uuid7_str
from iov_sdk.modules.observability.logging import configure_logging
from iov_sdk.modules.observability.tracing import current_traceparent, trace_id_from
from iov_sdk.settings import Settings, get_settings


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or get_settings()
    configure_logging(settings.log_level)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        container = build_container(settings)
        await container.startup()
        app.state.container = container
        try:
            yield
        finally:
            await container.shutdown()
            app.state.container = None

    app = FastAPI(
        title="IOV-SDK",
        version=settings.platform_version,
        description="车联网设备接入与物联平台后端 API",
        lifespan=lifespan,
    )
    app.state.settings = settings
    app.state.container = None

    @app.middleware("http")
    async def request_context(request: Request, call_next):  # type: ignore[no-untyped-def]
        request_id = request.headers.get("x-request-id") or uuid7_str()
        request.state.request_id = request_id
        request_id_ctx.set(request_id)
        trace_id_from(request.headers.get("traceparent"))
        response = await call_next(request)
        response.headers["X-Request-Id"] = request_id
        response.headers["traceparent"] = current_traceparent()
        return response

    register_error_handlers(app)
    app.include_router(system.router)
    app.include_router(catalog.router)
    app.include_router(runtime.router)
    app.include_router(inbound.router)
    app.include_router(governance.router)
    app.include_router(gateway.router)
    app.include_router(admin.router)
    app.include_router(certificates.router)
    app.include_router(credentials.router)
    app.include_router(device_access.router)
    app.include_router(ingest.router)
    app.include_router(command_reply.router)
    app.include_router(edge.router)
    app.include_router(streams.router)
    return app


app = create_app()
