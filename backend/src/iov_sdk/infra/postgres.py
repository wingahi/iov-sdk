"""PostgreSQL / Citus 连接池与事务封装。"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import asyncpg

from iov_sdk.kernel.errors import DependencyUnavailable
from iov_sdk.settings import Settings


class Postgres:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._pool: asyncpg.Pool | None = None

    @property
    def pool(self) -> asyncpg.Pool:
        if self._pool is None:
            raise DependencyUnavailable("postgres", "connection pool not initialized")
        return self._pool

    async def connect(self) -> None:
        if self._pool is not None:
            return
        if not self._settings.database_dsn:
            raise DependencyUnavailable("postgres", "IOV_DATABASE_DSN 未配置")
        try:
            self._pool = await asyncpg.create_pool(
                dsn=self._settings.database_dsn,
                min_size=self._settings.database_pool_min,
                max_size=self._settings.database_pool_max,
                command_timeout=self._settings.data_query_timeout_s,
                init=self._init_connection,
            )
        except (OSError, asyncpg.PostgresError) as exc:
            raise DependencyUnavailable("postgres", str(exc)) from exc

    @staticmethod
    async def _init_connection(conn: asyncpg.Connection) -> None:
        await conn.set_type_codec("jsonb", encoder=_json_encoder, decoder=_json_decoder, schema="pg_catalog")

    async def close(self) -> None:
        if self._pool is not None:
            await self._pool.close()
            self._pool = None

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[asyncpg.Connection]:
        try:
            async with self.pool.acquire() as conn:
                yield conn
        except asyncpg.PostgresError as exc:
            raise DependencyUnavailable("postgres", str(exc)) from exc

    @asynccontextmanager
    async def transaction(self) -> AsyncIterator[asyncpg.Connection]:
        try:
            async with self.pool.acquire() as conn:
                async with conn.transaction():
                    yield conn
        except asyncpg.PostgresError as exc:
            raise DependencyUnavailable("postgres", str(exc)) from exc

    async def fetch(self, sql: str, *args: Any) -> list[asyncpg.Record]:
        async with self.acquire() as conn:
            return await conn.fetch(sql, *args)

    async def fetchrow(self, sql: str, *args: Any) -> asyncpg.Record | None:
        async with self.acquire() as conn:
            return await conn.fetchrow(sql, *args)

    async def fetchval(self, sql: str, *args: Any) -> Any:
        async with self.acquire() as conn:
            return await conn.fetchval(sql, *args)

    async def execute(self, sql: str, *args: Any) -> str:
        async with self.acquire() as conn:
            return await conn.execute(sql, *args)


def _json_encoder(value: Any) -> str:
    import json

    return json.dumps(value, ensure_ascii=False, separators=(",", ":"), default=str)


def _json_decoder(value: str) -> Any:
    import json

    return json.loads(value)


def record_to_dict(record: asyncpg.Record | None) -> dict[str, Any] | None:
    if record is None:
        return None
    return dict(record)
