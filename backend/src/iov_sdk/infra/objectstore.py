"""S3 兼容对象存储适配器（SeaweedFS / AWS S3 等；原始报文、归档、WORM 锚定、导出产物）。"""

from __future__ import annotations

import asyncio
from typing import Any

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from iov_sdk.kernel.errors import DependencyUnavailable
from iov_sdk.settings import Settings


class ObjectStore:
    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: Any | None = None
        self._public_client: Any | None = None
        self._lock = asyncio.Lock()

    def _build_client(self, endpoint: str) -> Any:
        if not (endpoint and self._settings.s3_access_key):
            raise DependencyUnavailable("s3", "对象存储配置不完整")
        # 允许配置省略 scheme（如 127.0.0.1:9002），统一补全为 http
        endpoint_url = endpoint if "://" in endpoint else f"http://{endpoint}"
        return boto3.client(
            "s3",
            endpoint_url=endpoint_url,
            region_name=self._settings.s3_region,
            aws_access_key_id=self._settings.s3_access_key,
            aws_secret_access_key=self._settings.s3_secret_key,
            config=boto3.session.Config(
                signature_version="s3v4",
                retries={"max_attempts": 3},
                # 兼容 SeaweedFS 等自建 S3 网关：使用 path-style 寻址
                s3={"addressing_style": "path"},
            ),
        )

    async def _get_client(self) -> Any:
        if self._client is not None:
            return self._client
        async with self._lock:
            if self._client is not None:
                return self._client
            self._client = self._build_client(self._settings.s3_endpoint)
            return self._client

    async def _get_public_client(self) -> Any:
        """预签名必须使用对外地址签名，否则 Host 与签名不一致导致浏览器下载 403。"""
        if self._public_client is not None:
            return self._public_client
        async with self._lock:
            if self._public_client is not None:
                return self._public_client
            endpoint = self._settings.s3_public_endpoint or self._settings.s3_endpoint
            self._public_client = self._build_client(endpoint)
            return self._public_client

    async def put_bytes(
        self,
        bucket: str,
        key: str,
        body: bytes,
        *,
        content_type: str = "application/octet-stream",
    ) -> None:
        client = await self._get_client()
        try:
            await asyncio.to_thread(
                client.put_object,
                Bucket=bucket,
                Key=key,
                Body=body,
                ContentType=content_type,
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise DependencyUnavailable("s3", str(exc)) from exc

    async def get_bytes(self, bucket: str, key: str) -> bytes:
        client = await self._get_client()
        try:
            response = await asyncio.to_thread(client.get_object, Bucket=bucket, Key=key)
            return await asyncio.to_thread(response["Body"].read)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise DependencyUnavailable("s3", str(exc)) from exc

    async def presigned_url(self, bucket: str, key: str, *, expires_s: int = 3600) -> str:
        client = await self._get_public_client()
        try:
            return await asyncio.to_thread(
                client.generate_presigned_url,
                "get_object",
                Params={"Bucket": bucket, "Key": key},
                ExpiresIn=expires_s,
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise DependencyUnavailable("s3", str(exc)) from exc

    async def list_keys(self, bucket: str, prefix: str, *, limit: int = 1000) -> list[str]:
        client = await self._get_client()
        try:
            response = await asyncio.to_thread(
                client.list_objects_v2, Bucket=bucket, Prefix=prefix, MaxKeys=limit
            )
        except (BotoCoreError, ClientError, OSError) as exc:
            raise DependencyUnavailable("s3", str(exc)) from exc
        return [item["Key"] for item in response.get("Contents", [])]

    async def delete(self, bucket: str, key: str) -> None:
        client = await self._get_client()
        try:
            await asyncio.to_thread(client.delete_object, Bucket=bucket, Key=key)
        except (BotoCoreError, ClientError, OSError) as exc:
            raise DependencyUnavailable("s3", str(exc)) from exc
