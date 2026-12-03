"""ClickHouse HTTP 客户端：批量写入（去重 token）与查询。

对应《05》§1.8/§3.3：写入使用 ``insert_deduplication_token = eventId``；
查询由调用方决定是否使用 ``FINAL`` / ``argMax``。
"""

from __future__ import annotations

import json
import re
from datetime import UTC, date, datetime
from typing import Any
from uuid import UUID

import httpx

from iov_sdk.kernel.errors import DependencyUnavailable
from iov_sdk.settings import Settings

_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ClickHouseClient:
    def __init__(
        self,
        settings: Settings,
        *,
        url: str | None = None,
        database: str | None = None,
        user: str | None = None,
        password: str | None = None,
    ) -> None:
        self._url = (url or settings.clickhouse_url).rstrip("/")
        self._database = database or settings.clickhouse_database
        self._user = user or settings.clickhouse_user
        self._password = password if password is not None else settings.clickhouse_password
        self._timeout = settings.data_query_timeout_s
        if not self._url:
            raise DependencyUnavailable("clickhouse", "IOV_CLICKHOUSE_URL 未配置")
        self._client = httpx.AsyncClient(
            base_url=self._url,
            auth=(self._user, self._password) if self._user else None,
            timeout=httpx.Timeout(self._timeout, connect=3.0),
        )

    async def close(self) -> None:
        await self._client.aclose()

    def _table(self, table: str) -> str:
        if not _TABLE_RE.match(table):
            raise ValueError(f"非法表名: {table}")
        return f"{self._database}.{table}"

    async def insert(self, table: str, rows: list[dict[str, Any]], *, dedup_token: str) -> None:
        if not rows:
            return
        body = "\n".join(json.dumps(_jsonable(row), ensure_ascii=False) for row in rows)
        query = f"INSERT INTO {self._table(table)} FORMAT JSONEachRow"
        try:
            response = await self._client.post(
                "/",
                params={"query": query, "insert_deduplication_token": dedup_token},
                content=body.encode("utf-8"),
                headers={"Content-Type": "application/x-ndjson"},
            )
            response.raise_for_status()
        except (httpx.HTTPError, OSError) as exc:
            raise DependencyUnavailable("clickhouse", str(exc)) from exc

    async def query(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        try:
            response = await self._client.post(
                "/",
                params={"query": sql, "database": self._database, "default_format": "JSON"},
                data=params or {},
            )
            response.raise_for_status()
            payload = response.json()
        except (httpx.HTTPError, OSError, ValueError) as exc:
            raise DependencyUnavailable("clickhouse", str(exc)) from exc
        data = payload.get("data", [])
        return data if isinstance(data, list) else []

    async def command(self, sql: str, params: dict[str, Any] | None = None) -> None:
        try:
            response = await self._client.post(
                "/", params={"query": sql, "database": self._database}, data=params or {}
            )
            response.raise_for_status()
        except (httpx.HTTPError, OSError) as exc:
            raise DependencyUnavailable("clickhouse", str(exc)) from exc

    async def ping(self) -> None:
        await self.query("SELECT 1")


def _jsonable(value: Any) -> Any:
    if isinstance(value, dict):
        return {k: _jsonable(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_jsonable(v) for v in value]
    if isinstance(value, (datetime, date)):
        if isinstance(value, datetime):
            if value.tzinfo is None:
                value = value.replace(tzinfo=UTC)
            return value.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        return value.isoformat()
    if isinstance(value, UUID):
        return str(value)
    return value
