"""部署后联调验证（在 backend 容器内执行：python /app/deploy/verify.py）。

覆盖：健康检查、认证、目录/设备/模型/映射/驱动/配置/告警/订阅/审计/导出接口、
指令下发与回读、审计哈希链校验、ClickHouse 数据量、Kafka Topic、S3 Bucket。
"""

from __future__ import annotations

import asyncio
import json
import os
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import NAMESPACE_URL, uuid5

import httpx
import jwt

from iov_sdk.infra import Postgres
from iov_sdk.infra.repo.audit import AuditRepository
from iov_sdk.settings import Settings

BASE_URL = "http://127.0.0.1:8080"
RESULTS: list[tuple[bool, str]] = []


def check(ok: bool, message: str) -> bool:
    RESULTS.append((ok, message))
    print(f"{'PASS' if ok else 'FAIL'}  {message}", flush=True)
    return ok


def public_endpoint(settings: Settings) -> str:
    endpoint = settings.s3_public_endpoint or settings.s3_endpoint
    return endpoint if "://" in endpoint else f"http://{endpoint}"


def make_token(settings: Settings, tenant_id: str) -> str:
    now = int(time.time())
    claims = {
        "sub": "seed-verifier",
        "tenantId": tenant_id,
        "roles": ["platform_admin"],
        "iat": now,
        "exp": now + 3600,
    }
    if settings.jwt_issuer:
        claims["iss"] = settings.jwt_issuer
    if settings.jwt_audience:
        claims["aud"] = settings.jwt_audience
    return jwt.encode(claims, settings.jwt_hs256_secret, algorithm="HS256")


async def verify_pagination(
    client: httpx.AsyncClient, headers: dict[str, str]
) -> None:
    """游标分页回归：第二页必须能正常解析游标中的 ISO 时间。"""
    endpoints = [
        "/v1/vendors",
        "/v1/device-models",
        "/v1/devices",
        "/v1/models",
        "/v1/mappings",
        "/v1/drivers",
        "/v1/configs",
        "/v1/audit-logs",
        "/v1/exports",
    ]
    for path in endpoints:
        first = await client.get(path, headers=headers, params={"limit": 1})
        body = first.json() if first.status_code == 200 else {}
        cursor = body.get("nextCursor")
        if not cursor:
            check(first.status_code == 200, f"pagination {path} -> single page")
            continue
        second = await client.get(
            path, headers=headers, params={"limit": 1, "cursor": cursor}
        )
        second_body = second.json() if second.status_code == 200 else {}
        check(
            second.status_code == 200,
            f"pagination {path} page2 -> {second.status_code}, items={len(second_body.get('items', []))}",
        )


async def verify_http(settings: Settings, tenant_id: str) -> None:
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        ready = await client.get("/readyz")
        payload = ready.json() if ready.status_code == 200 else {}
        check(ready.status_code == 200 and payload.get("status") == "ready", f"readyz -> {payload}")

        # 列表类接口
        expected = {
            "/v1/tenants": 2,
            "/v1/vendors": 4,
            "/v1/device-models": 5,
            "/v1/devices": 12,
            "/v1/models": 4,
            "/v1/mappings": 4,
            "/v1/drivers": 4,
            "/v1/configs": 3,
            "/v1/alarms": 8,
            "/v1/subscriptions": 3,
            "/v1/audit-logs": 8,
            "/v1/exports": 0,
        }
        for path, minimum in expected.items():
            response = await client.get(path, headers=headers)
            body = response.json() if response.status_code == 200 else {}
            count = len(body.get("items", []))
            check(
                response.status_code == 200 and count >= minimum,
                f"GET {path} -> {response.status_code}, items={count} (>= {minimum})",
            )

        # 设备详情与子资源（使用固定种子设备，避免列表排序/并发写入影响）
        device_id = str(uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001"))
        for suffix in ("", "/tags", "/versions", "/commands"):
            response = await client.get(f"/v1/devices/{device_id}{suffix}", headers=headers)
            check(response.status_code == 200, f"GET /v1/devices/{{id}}{suffix} -> {response.status_code}")

        now = datetime.now(UTC)
        events = await client.get(
            f"/v1/devices/{device_id}/events",
            headers=headers,
            params={
                "from": (now - timedelta(days=2)).isoformat(),
                "to": now.isoformat(),
                "limit": 20,
            },
        )
        event_items = events.json().get("items", []) if events.status_code == 200 else []
        check(events.status_code == 200 and len(event_items) > 0, f"events query -> {len(event_items)} rows")

        properties = await client.get(f"/v1/devices/{device_id}/properties", headers=headers)
        check(properties.status_code == 200, f"properties read -> {properties.status_code}")

        # 指令下发 + 回读
        command = await client.post(
            f"/v1/devices/{device_id}/commands",
            headers=headers,
            json={"service": "calibrate", "params": {"offset": 0.1}, "timeoutMs": 3000},
        )
        command_body = command.json() if command.status_code in (200, 201) else {}
        check(command.status_code in (200, 201), f"create command -> {command.status_code}")
        if command_body.get("commandId"):
            read_back = await client.get(f"/v1/commands/{command_body['commandId']}", headers=headers)
            check(
                read_back.status_code == 200 and read_back.json().get("state") is not None,
                f"get command -> {read_back.status_code}, state={read_back.json().get('state')}",
            )

        # 映射校验
        mappings = (await client.get("/v1/mappings", headers=headers)).json()["items"]
        for mapping in mappings:
            result = await client.post(
                f"/v1/mappings/{mapping['mappingId']}/validate", headers=headers
            )
            body = result.json() if result.status_code == 200 else {}
            check(
                result.status_code == 200 and body.get("valid") is True,
                f"validate mapping {mapping['mappingKey']} -> valid={body.get('valid')}",
            )

        # 异步导出：创建设备导出任务并等待完成
        export = await client.post(
            "/v1/exports",
            headers=headers,
            json={
                "dataType": "devices",
                "format": "json",
                "fromTime": (now - timedelta(days=1)).isoformat(),
                "toTime": now.isoformat(),
                "deviceIds": [],
            },
        )
        export_body = export.json() if export.status_code == 201 else {}
        check(export.status_code == 201, f"create export -> {export.status_code}")
        task_id = export_body.get("taskId")
        if task_id:
            final: dict[str, Any] = {}
            for _ in range(30):
                await asyncio.sleep(2)
                response = await client.get(f"/v1/exports/{task_id}", headers=headers)
                final = response.json() if response.status_code == 200 else {}
                if final.get("status") in ("COMPLETED", "FAILED"):
                    break
            check(
                final.get("status") == "COMPLETED" and bool(final.get("downloadUrl")),
                f"export task -> status={final.get('status')}, rows={final.get('rowCount')}, "
                f"url={'yes' if final.get('downloadUrl') else 'no'}",
            )
            url = final.get("downloadUrl") or ""
            expected_prefix = public_endpoint(settings)
            check(
                url.startswith(expected_prefix),
                f"export download url host -> {url.split('/')[2] if '://' in url else url}",
            )
            pilot_token = make_token(
                settings, str(uuid5(NAMESPACE_URL, "iov-seed:tenant:pilot"))
            )
            cross = await client.get(
                f"/v1/exports/{task_id}",
                headers={"Authorization": f"Bearer {pilot_token}"},
            )
            check(cross.status_code == 404, f"export tenant isolation -> {cross.status_code}")

        await verify_pagination(client, headers)


async def verify_infra(settings: Settings, tenant_id: str) -> None:
    async with httpx.AsyncClient(base_url=settings.clickhouse_url, timeout=20.0) as client:
        for table, minimum in (("event", 40), ("alarm", 8), ("event_dlq", 1)):
            response = await client.post(
                "/",
                params={"query": f"SELECT count() AS c FROM iov.{table}", "default_format": "JSON"},
            )
            rows = response.json().get("data", []) if response.status_code == 200 else []
            count = int(rows[0]["c"]) if rows else 0
            check(response.status_code == 200 and count >= minimum, f"clickhouse {table} -> {count} rows")

    from aiokafka.admin import AIOKafkaAdminClient

    admin = AIOKafkaAdminClient(bootstrap_servers=settings.kafka_brokers.split(","))
    await admin.start()
    try:
        topics = set(await admin.list_topics())
        required = {"iov.raw", "iov.std", "iov.alarm", "iov.cmd", "iov.dlq", "iov.audit"}
        check(required.issubset(topics), f"kafka topics -> {sorted(required & topics)}")
    finally:
        await admin.close()

    import boto3

    s3 = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        region_name=settings.s3_region,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        config=boto3.session.Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    buckets = {item["Name"] for item in s3.list_buckets().get("Buckets", [])}
    check(
        {settings.s3_bucket_raw, settings.s3_bucket_archive, settings.s3_bucket_worm}.issubset(buckets),
        f"s3 buckets -> {sorted(buckets)}",
    )

    db = Postgres(settings)
    await db.connect()
    try:
        chain = await AuditRepository(db, settings.audit_hmac_key).verify(
            uuid5(NAMESPACE_URL, "iov-seed:tenant:demo")
        )
        check(chain["valid"], f"audit hash chain -> valid={chain['valid']}, checked={chain['checked']}")
    finally:
        await db.close()


async def verify_object_store(settings: Settings) -> None:
    """通过 ObjectStore 抽象验证 S3 兼容存储的写、读、列举、预签名链路。"""
    from iov_sdk.infra.objectstore import ObjectStore

    store = ObjectStore(settings)
    key = "seed/verify-roundtrip.json"
    body = json.dumps({"check": "objectstore", "ts": int(time.time())}).encode("utf-8")
    await store.put_bytes(settings.s3_bucket_raw, key, body, content_type="application/json")
    data = await store.get_bytes(settings.s3_bucket_raw, key)
    check(data == body, f"objectstore put/get roundtrip -> {len(data)} bytes")
    keys = await store.list_keys(settings.s3_bucket_raw, "seed/", limit=20)
    check(key in keys, f"objectstore list_keys -> {keys}")
    url = await store.presigned_url(settings.s3_bucket_raw, key, expires_s=60)
    check(bool(url), f"objectstore presigned url -> {url[:64]}...")
    expected_prefix = public_endpoint(settings)
    check(url.startswith(expected_prefix), f"presigned url is browser-facing -> {expected_prefix}")


async def verify_jwt_modes(settings: Settings) -> None:
    """实际验签两种模式：HS256 共享密钥 / JWKS 公钥集（含缓存与不可用策略）。"""
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    from iov_sdk.infra.redis import RedisStore
    from iov_sdk.kernel.errors import AppError
    from iov_sdk.modules.iam.tokens import TokenVerifier

    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.PKCS8,
        serialization.NoEncryption(),
    ).decode()
    jwk = json.loads(jwt.algorithms.RSAAlgorithm.to_jwk(private_key.public_key()))
    jwk.update({"kid": "verify-key", "alg": "RS256", "use": "sig"})
    jwks_doc = {"keys": [jwk]}

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 约定
            body = json.dumps(jwks_doc).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args: Any) -> None:
            return None

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    jwks_url = f"http://127.0.0.1:{server.server_port}/jwks.json"

    tenant = str(uuid5(NAMESPACE_URL, "iov-seed:tenant:demo"))
    now = int(time.time())
    claims: dict[str, Any] = {
        "sub": "jwt-mode-tester",
        "tenantId": tenant,
        "roles": ["readonly"],
        "iat": now,
        "exp": now + 600,
    }
    if settings.jwt_issuer:
        claims["iss"] = settings.jwt_issuer
    if settings.jwt_audience:
        claims["aud"] = settings.jwt_audience
    hs_token = jwt.encode(claims, settings.jwt_hs256_secret, algorithm="HS256")
    rs_token = jwt.encode(claims, private_pem, algorithm="RS256", headers={"kid": "verify-key"})

    async def run() -> None:
        redis_store = RedisStore(settings)
        await redis_store.connect()
        try:
            hs_verifier = TokenVerifier(
                settings.model_copy(update={"jwt_verify_mode": "hs256"}), redis_store
            )
            principal = await hs_verifier.verify(hs_token)
            check(principal.tenant_id == tenant, "jwt hs256 mode -> verified")
            try:
                await hs_verifier.verify(rs_token)
                check(False, "jwt hs256 mode rejects RS256 -> expected failure")
            except AppError as exc:
                check(
                    exc.code == "AUTH_INVALID_TOKEN",
                    f"jwt hs256 mode rejects RS256 -> {exc.code}",
                )

            jwks_verifier = TokenVerifier(
                settings.model_copy(
                    update={
                        "jwt_verify_mode": "jwks",
                        "jwt_jwks_url": jwks_url,
                        "jwt_allowed_algorithms": "RS256",
                        "jwks_failure_policy": "fail_closed",
                    }
                ),
                redis_store,
            )
            principal = await jwks_verifier.verify(rs_token)
            check(principal.tenant_id == tenant, "jwt jwks mode -> verified")
            try:
                await jwks_verifier.verify(hs_token)
                check(False, "jwt jwks mode rejects HS256 -> expected failure")
            except AppError as exc:
                check(
                    exc.code == "AUTH_INVALID_TOKEN",
                    f"jwt jwks mode rejects HS256 -> {exc.code}",
                )

            stale_verifier = TokenVerifier(
                settings.model_copy(
                    update={
                        "jwt_verify_mode": "jwks",
                        "jwt_jwks_url": jwks_url,
                        "jwt_allowed_algorithms": "RS256",
                        "jwks_ttl_s": 0,
                        "jwks_failure_policy": "use_stale",
                        "jwks_stale_ttl_s": 3600,
                    }
                ),
                redis_store,
            )
            await stale_verifier.verify(rs_token)  # 提供方在线时预热缓存

            server.shutdown()
            server.server_close()

            principal = await jwks_verifier.verify(rs_token)
            check(principal.subject == "jwt-mode-tester", "jwt jwks cache hit while provider down")
            principal = await stale_verifier.verify(rs_token)
            check(principal.subject == "jwt-mode-tester", "jwt jwks use_stale policy -> verified")

            cold_verifier = TokenVerifier(
                settings.model_copy(
                    update={
                        "jwt_verify_mode": "jwks",
                        "jwt_jwks_url": jwks_url,
                        "jwt_allowed_algorithms": "RS256",
                        "jwks_failure_policy": "fail_closed",
                    }
                ),
                redis_store,
            )
            try:
                await cold_verifier.verify(rs_token)
                check(False, "jwt jwks fail_closed -> expected failure")
            except AppError as exc:
                check(exc.code == "AUTH_CACHE_MISS", f"jwt jwks fail_closed -> {exc.code}")
        finally:
            await redis_store.close()

    await run()


async def main() -> None:
    settings = Settings()
    tenant_id = str(uuid5(NAMESPACE_URL, "iov-seed:tenant:demo"))
    print(f"demo tenantId={tenant_id}", flush=True)
    await verify_http(settings, tenant_id)
    await verify_infra(settings, tenant_id)
    await verify_object_store(settings)
    await verify_jwt_modes(settings)
    failed = [message for ok, message in RESULTS if not ok]
    print(f"\n{len(RESULTS) - len(failed)}/{len(RESULTS)} checks passed", flush=True)
    if failed:
        print(json.dumps(failed, ensure_ascii=False, indent=2), file=sys.stderr, flush=True)
        raise SystemExit(1)


if __name__ == "__main__":
    asyncio.run(main())
