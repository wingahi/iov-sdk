"""统一错误处理：稳定错误码、camelCase 错误体与 requestId。"""

from __future__ import annotations

import logging

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from iov_sdk.kernel import request_id_ctx
from iov_sdk.kernel.errors import AppError, ErrorCode
from iov_sdk.modules.observability.metrics import METRICS

logger = logging.getLogger("iov.api")


def _request_id(request: Request) -> str:
    return getattr(request.state, "request_id", None) or request_id_ctx.get()


def register_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(AppError)
    async def handle_app_error(request: Request, exc: AppError) -> JSONResponse:
        if exc.http_status in (401, 403):
            METRICS.auth_denied_total.labels(reason=exc.code).inc()
        return JSONResponse(
            status_code=exc.http_status,
            content=exc.body(_request_id(request)),
            headers=exc.headers or None,
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation(request: Request, exc: RequestValidationError) -> JSONResponse:
        app_error = AppError(
            ErrorCode.INVALID_ARGUMENT,
            "请求参数校验失败",
            details={"errors": jsonable_encoder(exc.errors())},
        )
        return JSONResponse(status_code=400, content=app_error.body(_request_id(request)))

    @app.exception_handler(Exception)
    async def handle_unexpected(request: Request, exc: Exception) -> JSONResponse:
        logger.exception("未捕获异常 requestId=%s", _request_id(request))
        app_error = AppError(ErrorCode.INTERNAL_ERROR, "internal error")
        return JSONResponse(status_code=500, content=app_error.body(_request_id(request)))
