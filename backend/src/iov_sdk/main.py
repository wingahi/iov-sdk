"""进程入口：``iov-api`` 脚本与 ``python -m iov_sdk.main``。"""

from __future__ import annotations

import uvicorn

from iov_sdk.api.app import create_app
from iov_sdk.settings import get_settings


def run() -> None:
    settings = get_settings()
    settings.validate_for_runtime()
    uvicorn.run(
        create_app(settings),
        host="0.0.0.0",
        port=8080,  # noqa: S104 - 容器内监听
        proxy_headers=True,
        forwarded_allow_ips="*",
        log_config=None,
    )


if __name__ == "__main__":
    run()
