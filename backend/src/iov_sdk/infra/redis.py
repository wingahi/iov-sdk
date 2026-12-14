"""Redis：短窗口限流、会话、deny list 与临时缓存。

Redis 只承担短窗口能力，不承担 eventId 全量去重（见《05》§1.8/§5.1）。
"""

from __future__ import annotations

import json
from typing import Any

import redis.asyncio as aioredis
from redis.exceptions import RedisError

from iov_sdk.kernel.errors import DependencyUnavailable
from iov_sdk.settings import Settings


class RedisStore:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: aioredis.Redis | None = None

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            raise DependencyUnavailable("redis", "client not initialized")
        return self._client

    async def connect(self) -> None:
        if self._client is not None:
            return
        if not self._settings.redis_url:
            raise DependencyUnavailable("redis", "IOV_REDIS_URL 未配置")
        client = aioredis.from_url(
            self._settings.redis_url,
            encoding="utf-8",
            decode_responses=True,
            socket_connect_timeout=2,
            socket_timeout=2,
        )
        try:
            await client.ping()
        except (RedisError, OSError) as exc:
            await client.aclose()
            raise DependencyUnavailable("redis", str(exc)) from exc
        self._client = client

    async def close(self) -> None:
        if self._client is not None:
            await self._client.aclose()
            self._client = None

    async def rate_limit(
        self, key: str, limit: int, window_s: int, amount: int = 1
    ) -> tuple[bool, int]:
        """固定窗口计数；返回 (是否放行, 建议 Retry-After 秒)。"""
        if limit <= 0:
            return True, 0
        try:
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.incr(key, amount=max(1, int(amount)))
                pipe.expire(key, window_s, nx=True)
                current, _ = await pipe.execute()
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc
        if int(current) > limit:
            return False, window_s
        return True, 0

    async def set_nx(self, key: str, value: str, ttl_s: int) -> bool:
        """SET NX EX：返回 True 表示首次占位成功。"""
        try:
            return bool(await self.client.set(key, value, ex=ttl_s, nx=True))
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def delete(self, key: str) -> None:
        try:
            await self.client.delete(key)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def get_json(self, key: str) -> Any | None:
        try:
            raw = await self.client.get(key)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc
        return json.loads(raw) if raw else None

    async def set_json(self, key: str, value: Any, ttl_s: int | None = None) -> None:
        try:
            await self.client.set(key, json.dumps(value, default=str), ex=ttl_s)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def get_str(self, key: str) -> str | None:
        try:
            return await self.client.get(key)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def set_str(self, key: str, value: str, ttl_s: int | None = None) -> None:
        try:
            await self.client.set(key, value, ex=ttl_s)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def increment(self, key: str, ttl_s: int) -> int:
        try:
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.incr(key)
                pipe.expire(key, ttl_s, nx=True)
                value, _ = await pipe.execute()
            return int(value)
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def is_denied(self, fingerprint: str) -> bool:
        try:
            return bool(await self.client.sismember("auth:deny_list", fingerprint))
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def add_denied(self, fingerprint: str, ttl_s: int) -> None:
        """紧急吊销写入 deny list；TTL 覆盖证书剩余有效期，避免无限增长。"""
        try:
            async with self.client.pipeline(transaction=True) as pipe:
                pipe.sadd("auth:deny_list", fingerprint)
                pipe.expire("auth:deny_list", ttl_s)
                await pipe.execute()
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc

    async def close_session(self, session_id: str) -> None:
        try:
            await self.client.delete(f"auth:session:{session_id}")
        except (RedisError, OSError) as exc:
            raise DependencyUnavailable("redis", str(exc)) from exc
