"""部署后联调验证（在 backend 容器内执行：python /app/deploy/verify.py）。

覆盖：健康检查、认证、目录/设备/模型/映射/驱动/配置/告警/订阅/审计/导出接口、
指令下发与回读、驱动沙箱运行时（IPC/健康/崩溃重启）、审计哈希链校验、
ClickHouse 数据量、Kafka Topic、S3 Bucket。
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import secrets
import struct
import sys
import time
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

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


def make_token(settings: Settings, tenant_id: str, roles: list[str] | None = None) -> str:
    now = int(time.time())
    claims = {
        "sub": "seed-verifier",
        "tenantId": tenant_id,
        "roles": roles or ["platform_admin"],
        "iat": now,
        "exp": now + 3600,
    }
    if settings.jwt_issuer:
        claims["iss"] = settings.jwt_issuer
    if settings.jwt_audience:
        claims["aud"] = settings.jwt_audience
    return jwt.encode(claims, settings.jwt_hs256_secret, algorithm="HS256")


async def verify_pagination(client: httpx.AsyncClient, headers: dict[str, str]) -> None:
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
        second = await client.get(path, headers=headers, params={"limit": 1, "cursor": cursor})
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

        # 设备激活、心跳与配置拉取（创建临时设备，结束后软删除）
        lifecycle_id = str(uuid4())
        created = await client.post(
            "/v1/devices",
            headers=headers,
            json={
                "deviceId": lifecycle_id,
                "deviceKey": f"verify-lifecycle-{uuid4().hex[:8]}",
                "driverId": str(uuid5(NAMESPACE_URL, "iov-seed:driver:onvif")),
                "modelId": str(uuid5(NAMESPACE_URL, "iov-seed:dm:cam-4k")),
            },
        )
        created_body = created.json() if created.status_code == 201 else {}
        check(created.status_code == 201, f"create lifecycle device -> {created.status_code}")
        if created_body.get("deviceId"):
            try:
                activated = await client.post(f"/v1/devices/{lifecycle_id}/activate", headers=headers)
                activated_body = activated.json() if activated.status_code == 200 else {}
                check(
                    activated.status_code == 200
                    and activated_body.get("status") == "ACTIVE"
                    and bool(activated_body.get("activatedAt")),
                    f"activate device -> {activated.status_code}, status={activated_body.get('status')}",
                )
                heartbeat = await client.post(f"/v1/devices/{lifecycle_id}/heartbeat", headers=headers)
                heartbeat_body = heartbeat.json() if heartbeat.status_code == 200 else {}
                check(
                    heartbeat.status_code == 200
                    and heartbeat_body.get("status") == "ACTIVE"
                    and bool(heartbeat_body.get("lastHeartbeatAt")),
                    f"heartbeat device -> {heartbeat.status_code}, "
                    f"lastHeartbeatAt={heartbeat_body.get('lastHeartbeatAt')}",
                )

                cell_id = created_body.get("cellId") or settings.cell_id or "cell-a"
                published = await client.post(
                    "/v1/configs",
                    headers=headers,
                    json={
                        "scope": {"cellId": cell_id, "percent": 100},
                        "payload": {"verify": True, "telemetryIntervalS": 30},
                        "version": f"9.{int(time.time()) % 100000}.0",
                    },
                )
                published_body = published.json() if published.status_code == 201 else {}
                check(published.status_code == 201, f"publish config -> {published.status_code}")
                pull = await client.get(f"/v1/devices/{lifecycle_id}/config", headers=headers)
                pull_body = pull.json() if pull.status_code == 200 else {}
                check(
                    pull.status_code == 200
                    and str(pull_body.get("versionId")) == str(published_body.get("versionId"))
                    and bool(pull_body.get("deliveryId"))
                    and pull_body.get("targetType") == "DEVICE",
                    f"device config pull -> {pull.status_code}, version={pull_body.get('version')}",
                )
                edge = await client.get(
                    "/v1/edges/verify-edge/config",
                    headers=headers,
                    params={"cellId": cell_id},
                )
                edge_body = edge.json() if edge.status_code == 200 else {}
                check(
                    edge.status_code == 200
                    and str(edge_body.get("versionId")) == str(published_body.get("versionId"))
                    and edge_body.get("targetType") == "EDGE",
                    f"edge config pull -> {edge.status_code}, version={edge_body.get('version')}",
                )
                no_config = await client.get(
                    "/v1/edges/verify-edge/config",
                    headers=headers,
                    params={"cellId": "cell-not-exists"},
                )
                check(no_config.status_code == 204, f"edge config absent -> {no_config.status_code}")
            finally:
                await client.delete(f"/v1/devices/{lifecycle_id}", headers=headers)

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
            result = await client.post(f"/v1/mappings/{mapping['mappingId']}/validate", headers=headers)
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
            pilot_token = make_token(settings, str(uuid5(NAMESPACE_URL, "iov-seed:tenant:pilot")))
            cross = await client.get(
                f"/v1/exports/{task_id}",
                headers={"Authorization": f"Bearer {pilot_token}"},
            )
            check(cross.status_code == 404, f"export tenant isolation -> {cross.status_code}")

        await verify_pagination(client, headers)


async def verify_delete_admin(settings: Settings, tenant_id: str) -> None:
    """删除/取消能力与畸形 JWT 回归：vendor/device_model/model/tenant/tag/export（《05》§4.3）。"""
    from iov_sdk.infra.objectstore import ObjectStore

    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    suffix = uuid4().hex[:8]
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        good = make_token(settings, tenant_id)
        bad_signature = good[:-1] + ("x" if good[-1] != "x" else "y")
        for label, token in (
            ("not-a-jwt", "not-a-jwt"),
            ("bad-segments", "a.b.c"),
            ("bad-signature", bad_signature),
        ):
            response = await client.get("/v1/devices", headers={"Authorization": f"Bearer {token}"})
            body = response.json() if response.status_code == 401 else {}
            check(
                response.status_code == 401 and body.get("code") == "AUTH_INVALID_TOKEN",
                f"malformed jwt {label} -> {response.status_code}, code={body.get('code')}",
            )

        driver_id = str(uuid5(NAMESPACE_URL, "iov-seed:driver:onvif"))
        seed_model_id = str(uuid5(NAMESPACE_URL, "iov-seed:dm:cam-4k"))

        # 设备标签编辑与删除
        device_id = str(uuid4())
        device = await client.post(
            "/v1/devices",
            headers=headers,
            json={
                "deviceId": device_id,
                "deviceKey": f"verify-tag-{suffix}",
                "driverId": driver_id,
                "modelId": seed_model_id,
            },
        )
        check(device.status_code == 201, f"create tag device -> {device.status_code}")
        try:
            added = await client.post(
                f"/v1/devices/{device_id}/tags", headers=headers, json={"key": "verify-tag", "value": "v1"}
            )
            added_body = added.json() if added.status_code == 200 else []
            check(
                added.status_code == 200 and any(item.get("value") == "v1" for item in added_body),
                f"add tag -> {added.status_code}",
            )
            updated = await client.put(
                f"/v1/devices/{device_id}/tags/verify-tag", headers=headers, json={"value": "v2"}
            )
            updated_body = updated.json() if updated.status_code == 200 else []
            check(
                updated.status_code == 200
                and any(item.get("key") == "verify-tag" and item.get("value") == "v2" for item in updated_body),
                f"update tag -> {updated.status_code}",
            )
            removed = await client.delete(f"/v1/devices/{device_id}/tags/verify-tag", headers=headers)
            removed_body = removed.json() if removed.status_code == 200 else []
            check(
                removed.status_code == 200
                and all(item.get("key") != "verify-tag" for item in removed_body),
                f"delete tag -> {removed.status_code}",
            )
            missing = await client.delete(f"/v1/devices/{device_id}/tags/verify-tag", headers=headers)
            missing_body = missing.json() if missing.status_code == 404 else {}
            check(
                missing.status_code == 404 and missing_body.get("code") == "TAG_NOT_FOUND",
                f"delete missing tag -> {missing.status_code}, code={missing_body.get('code')}",
            )
        finally:
            await client.delete(f"/v1/devices/{device_id}", headers=headers)

        # 厂商 / 设备型号删除与被引用约束
        vendor = await client.post(
            "/v1/vendors", headers=headers, json={"name": f"verify-delete-vendor-{suffix}"}
        )
        vendor_body = vendor.json() if vendor.status_code == 201 else {}
        vendor_id = vendor_body.get("vendorId")
        check(vendor.status_code == 201 and bool(vendor_id), f"create delete vendor -> {vendor.status_code}")
        model = await client.post(
            "/v1/device-models",
            headers=headers,
            json={
                "vendorId": vendor_id,
                "name": f"verify-delete-model-{suffix}",
                "deviceType": "camera",
                "protocol": "RTSP",
                "modelVersion": "1.0.0",
            },
        )
        model_body = model.json() if model.status_code == 201 else {}
        model_id = model_body.get("modelId")
        check(model.status_code == 201 and bool(model_id), f"create delete device model -> {model.status_code}")
        blocked_vendor = await client.delete(f"/v1/vendors/{vendor_id}", headers=headers)
        blocked_vendor_body = blocked_vendor.json() if blocked_vendor.status_code == 409 else {}
        check(
            blocked_vendor.status_code == 409 and blocked_vendor_body.get("code") == "VENDOR_IN_USE",
            f"delete vendor in use -> {blocked_vendor.status_code}, code={blocked_vendor_body.get('code')}",
        )
        bound_device_id = str(uuid4())
        bound = await client.post(
            "/v1/devices",
            headers=headers,
            json={
                "deviceId": bound_device_id,
                "deviceKey": f"verify-delete-device-{suffix}",
                "driverId": driver_id,
                "modelId": model_id,
            },
        )
        check(bound.status_code == 201, f"create bound device -> {bound.status_code}")
        blocked_model = await client.delete(f"/v1/device-models/{model_id}", headers=headers)
        blocked_model_body = blocked_model.json() if blocked_model.status_code == 409 else {}
        check(
            blocked_model.status_code == 409 and blocked_model_body.get("code") == "DEVICE_MODEL_IN_USE",
            f"delete device model in use -> {blocked_model.status_code}, code={blocked_model_body.get('code')}",
        )
        await client.delete(f"/v1/devices/{bound_device_id}", headers=headers)
        deleted_model = await client.delete(f"/v1/device-models/{model_id}", headers=headers)
        check(deleted_model.status_code == 204, f"delete device model -> {deleted_model.status_code}")
        deleted_vendor = await client.delete(f"/v1/vendors/{vendor_id}", headers=headers)
        check(deleted_vendor.status_code == 204, f"delete vendor -> {deleted_vendor.status_code}")
        vendors = await client.get("/v1/vendors", headers=headers, params={"limit": 200})
        check(
            all(str(item.get("vendorId")) != vendor_id for item in vendors.json().get("items", [])),
            "deleted vendor still listed",
        )

        # 物模型删除（仅草稿）
        model_key = f"verify-delete-model-{suffix}"
        created_model = await client.post(
            "/v1/models",
            headers=headers,
            json={
                "modelId": model_key,
                "productKey": f"verify{suffix}",
                "modelVersion": "1.0.0",
                "schemaVersion": "1.0.0",
                "properties": [],
                "events": [],
                "services": [],
            },
        )
        check(created_model.status_code == 201, f"create draft model -> {created_model.status_code}")
        deleted_model_def = await client.delete(f"/v1/models/{model_key}", headers=headers)
        check(deleted_model_def.status_code == 204, f"delete draft model -> {deleted_model_def.status_code}")
        models = await client.get("/v1/models", headers=headers, params={"limit": 200})
        check(
            all(str(item.get("modelId")) != model_key for item in models.json().get("items", [])),
            "deleted model still listed",
        )

        # 租户删除
        tenant = await client.post(
            "/v1/tenants", headers=headers, json={"name": f"verify-delete-tenant-{suffix}"}
        )
        tenant_body = tenant.json() if tenant.status_code == 201 else {}
        new_tenant_id = tenant_body.get("tenantId")
        check(tenant.status_code == 201 and bool(new_tenant_id), f"create delete tenant -> {tenant.status_code}")
        deleted_tenant = await client.delete(f"/v1/tenants/{new_tenant_id}", headers=headers)
        check(deleted_tenant.status_code == 204, f"delete tenant -> {deleted_tenant.status_code}")
        tenants = await client.get("/v1/tenants", headers=headers)
        check(
            all(str(item.get("tenantId")) != new_tenant_id for item in tenants.json().get("items", [])),
            "deleted tenant still listed",
        )

        # 导出任务取消与删除（对象回收）
        db = Postgres(settings)
        await db.connect()
        store = ObjectStore(settings)
        running_id = uuid4()
        completed_id = uuid4()
        object_key = f"exports/{tenant_id}/{completed_id}.json"
        try:
            await db.execute(
                """
                INSERT INTO export_task (task_id, tenant_id, data_type, format, request, status)
                VALUES ($1,$2,'devices','json',$3,'RUNNING')
                """,
                running_id,
                UUID(tenant_id),
                {},
            )
            delete_running = await client.delete(f"/v1/exports/{running_id}", headers=headers)
            delete_running_body = delete_running.json() if delete_running.status_code == 409 else {}
            check(
                delete_running.status_code == 409
                and delete_running_body.get("code") == "EXPORT_INVALID_STATE",
                f"delete running export -> {delete_running.status_code}, code={delete_running_body.get('code')}",
            )
            canceled = await client.post(f"/v1/exports/{running_id}/cancel", headers=headers)
            canceled_body = canceled.json() if canceled.status_code == 200 else {}
            check(
                canceled.status_code == 200 and canceled_body.get("status") == "CANCELED",
                f"cancel export -> {canceled.status_code}, status={canceled_body.get('status')}",
            )
            cancel_again = await client.post(f"/v1/exports/{running_id}/cancel", headers=headers)
            check(cancel_again.status_code == 409, f"cancel canceled export -> {cancel_again.status_code}")
            removed_export = await client.delete(f"/v1/exports/{running_id}", headers=headers)
            check(removed_export.status_code == 204, f"delete canceled export -> {removed_export.status_code}")

            await store.put_bytes(settings.s3_bucket_archive, object_key, b'{"verify": true}')
            await db.execute(
                """
                INSERT INTO export_task
                    (task_id, tenant_id, data_type, format, request, status, object_key)
                VALUES ($1,$2,'devices','json',$3,'COMPLETED',$4)
                """,
                completed_id,
                UUID(tenant_id),
                {},
                object_key,
            )
            before = await store.list_keys(settings.s3_bucket_archive, object_key, limit=10)
            check(object_key in before, f"export object uploaded -> {len(before)} keys")
            removed_completed = await client.delete(f"/v1/exports/{completed_id}", headers=headers)
            check(removed_completed.status_code == 204, f"delete completed export -> {removed_completed.status_code}")
            after = await store.list_keys(settings.s3_bucket_archive, object_key, limit=10)
            check(object_key not in after, f"export object reclaimed -> {len(after)} keys")
            gone = await client.get(f"/v1/exports/{completed_id}", headers=headers)
            gone_body = gone.json() if gone.status_code == 404 else {}
            check(
                gone.status_code == 404 and gone_body.get("code") == "EXPORT_NOT_FOUND",
                f"get deleted export -> {gone.status_code}, code={gone_body.get('code')}",
            )
        finally:
            await db.execute(
                "DELETE FROM export_task WHERE task_id = ANY($1::uuid[])", [running_id, completed_id]
            )
            await db.close()


async def verify_device_certificates(settings: Settings, tenant_id: str) -> None:
    """设备证书签发/轮换/吊销、CRL 分发与 mTLS 接入链路。"""
    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec
    from cryptography.x509.oid import NameOID

    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    read_only = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        device_id = str(uuid4())
        created = await client.post(
            "/v1/devices",
            headers=headers,
            json={
                "deviceId": device_id,
                "deviceKey": f"verify-cert-{uuid4().hex[:8]}",
                "driverId": str(uuid5(NAMESPACE_URL, "iov-seed:driver:onvif")),
                "modelId": str(uuid5(NAMESPACE_URL, "iov-seed:dm:cam-4k")),
            },
        )
        if not check(created.status_code == 201, f"create cert device -> {created.status_code}"):
            return
        try:
            activated = await client.post(f"/v1/devices/{device_id}/activate", headers=headers)
            check(activated.status_code == 200, f"activate cert device -> {activated.status_code}")

            denied = await client.post(
                f"/v1/devices/{device_id}/certificates",
                headers=read_only,
                json={"keyType": "ec"},
            )
            check(denied.status_code == 403, f"cert issue requires permission -> {denied.status_code}")

            issued = await client.post(
                f"/v1/devices/{device_id}/certificates",
                headers=headers,
                json={"keyType": "ec"},
            )
            issued_body = issued.json() if issued.status_code == 201 else {}
            check(
                issued.status_code == 201
                and issued_body.get("status") == "ACTIVE"
                and bool(issued_body.get("privateKeyPem"))
                and str(issued_body.get("certificatePem", "")).startswith("-----BEGIN CERTIFICATE-----"),
                f"issue certificate -> {issued.status_code}, status={issued_body.get('status')}",
            )
            if issued.status_code != 201:
                return
            cert_id = issued_body["certId"]
            cert_pem = issued_body["certificatePem"]
            cert_header = {"X-Client-Cert": quote(cert_pem, safe="")}

            duplicate = await client.post(
                f"/v1/devices/{device_id}/certificates",
                headers=headers,
                json={"keyType": "ec"},
            )
            check(
                duplicate.status_code == 409,
                f"duplicate certificate rejected -> {duplicate.status_code}",
            )

            listed = await client.get(f"/v1/devices/{device_id}/certificates", headers=headers)
            listed_body = listed.json() if listed.status_code == 200 else {}
            check(
                listed.status_code == 200
                and any(str(item.get("certId")) == str(cert_id) for item in listed_body.get("items", [])),
                f"list certificates -> {listed.status_code}, items={len(listed_body.get('items', []))}",
            )
            fetched = await client.get(f"/v1/devices/{device_id}/certificates/{cert_id}", headers=headers)
            check(fetched.status_code == 200, f"get certificate -> {fetched.status_code}")

            ca = await client.get("/v1/device-ca", headers=headers)
            ca_body = ca.json() if ca.status_code == 200 else {}
            check(
                ca.status_code == 200
                and str(ca_body.get("certificatePem", "")).startswith("-----BEGIN CERTIFICATE-----"),
                f"device CA info -> {ca.status_code}",
            )
            crl = await client.get("/v1/device-ca/crl")
            check(
                crl.status_code == 200 and b"BEGIN X509 CRL" in crl.content,
                f"device CRL download -> {crl.status_code}, bytes={len(crl.content)}",
            )

            handshake = await client.post("/v1/device-access/handshake", headers=cert_header)
            handshake_body = handshake.json() if handshake.status_code == 200 else {}
            check(
                handshake.status_code == 200
                and str(handshake_body.get("deviceId")) == device_id
                and handshake_body.get("authMethod") == "mtls",
                f"mtls handshake -> {handshake.status_code}, device={handshake_body.get('deviceId')}",
            )
            missing = await client.post("/v1/device-access/handshake")
            check(missing.status_code == 401, f"mtls missing cert rejected -> {missing.status_code}")
            malformed = await client.post(
                "/v1/device-access/handshake",
                headers={"X-Client-Cert": quote("not-a-certificate", safe="")},
            )
            check(malformed.status_code == 401, f"mtls malformed cert rejected -> {malformed.status_code}")

            rogue_key = ec.generate_private_key(ec.SECP256R1())
            rogue_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "rogue-device-ca")])
            rogue_now = datetime.now(UTC)
            rogue_cert = (
                x509.CertificateBuilder()
                .subject_name(rogue_name)
                .issuer_name(rogue_name)
                .public_key(rogue_key.public_key())
                .serial_number(x509.random_serial_number())
                .not_valid_before(rogue_now - timedelta(minutes=1))
                .not_valid_after(rogue_now + timedelta(days=1))
                .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
                .add_extension(
                    x509.KeyUsage(
                        digital_signature=True,
                        content_commitment=False,
                        key_encipherment=False,
                        data_encipherment=False,
                        key_agreement=False,
                        key_cert_sign=True,
                        crl_sign=True,
                        encipher_only=False,
                        decipher_only=False,
                    ),
                    critical=True,
                )
                .sign(rogue_key, hashes.SHA256())
            )
            rogue_pem = rogue_cert.public_bytes(serialization.Encoding.PEM).decode("ascii")
            rogue = await client.post(
                "/v1/device-access/handshake",
                headers={"X-Client-Cert": quote(rogue_pem, safe="")},
            )
            check(rogue.status_code == 401, f"mtls untrusted CA rejected -> {rogue.status_code}")

            # 轮换：设备自持私钥（CSR），平台不返回私钥
            csr_key = ec.generate_private_key(ec.SECP256R1())
            csr = x509.CertificateSigningRequestBuilder().subject_name(x509.Name([])).sign(csr_key, hashes.SHA256())
            csr_pem = csr.public_bytes(serialization.Encoding.PEM).decode("ascii")
            rotated = await client.post(
                f"/v1/devices/{device_id}/certificates/rotate",
                headers=headers,
                json={"csrPem": csr_pem, "keyType": "ec"},
            )
            rotated_body = rotated.json() if rotated.status_code == 201 else {}
            check(
                rotated.status_code == 201
                and rotated_body.get("privateKeyPem") is None
                and rotated_body.get("previous", {}).get("status") == "ROTATING",
                f"rotate certificate via CSR -> {rotated.status_code}, "
                f"previous={rotated_body.get('previous', {}).get('status')}",
            )
            if rotated.status_code == 201:
                new_cert_id = rotated_body["certId"]
                new_cert_pem = rotated_body["certificatePem"]
                new_serial = int(rotated_body["serialNumber"])
                new_header = {"X-Client-Cert": quote(new_cert_pem, safe="")}
                old_hs = await client.post("/v1/device-access/handshake", headers=cert_header)
                new_hs = await client.post("/v1/device-access/handshake", headers=new_header)
                check(
                    old_hs.status_code == 200 and new_hs.status_code == 200,
                    f"rotation dual-trust -> old={old_hs.status_code}, new={new_hs.status_code}",
                )

                heartbeat = await client.post("/v1/device-access/heartbeat", headers=cert_header)
                check(
                    heartbeat.status_code == 200 and heartbeat.json().get("status") == "ACTIVE",
                    f"mtls heartbeat -> {heartbeat.status_code}",
                )
                config_pull = await client.get("/v1/device-access/config", headers=cert_header)
                check(
                    config_pull.status_code in (200, 204),
                    f"mtls config pull -> {config_pull.status_code}",
                )

                revoked = await client.post(
                    f"/v1/devices/{device_id}/certificates/{new_cert_id}/revoke",
                    headers=headers,
                    json={"reason": "verify"},
                )
                revoked_body = revoked.json() if revoked.status_code == 200 else {}
                check(
                    revoked.status_code == 200 and revoked_body.get("status") == "REVOKED",
                    f"revoke certificate -> {revoked.status_code}, status={revoked_body.get('status')}",
                )
                revoked_hs = await client.post("/v1/device-access/handshake", headers=new_header)
                old_hs_after = await client.post("/v1/device-access/handshake", headers=cert_header)
                check(
                    revoked_hs.status_code == 401 and old_hs_after.status_code == 200,
                    f"revoked cert denied, rotating cert allowed -> "
                    f"revoked={revoked_hs.status_code}, old={old_hs_after.status_code}",
                )

                crl_after = await client.get("/v1/device-ca/crl")
                crl_obj = x509.load_pem_x509_crl(crl_after.content) if crl_after.status_code == 200 else None
                revoked_serials = {entry.serial_number for entry in crl_obj} if crl_obj else set()
                check(
                    new_serial in revoked_serials,
                    f"CRL contains revoked serial -> {new_serial in revoked_serials}",
                )

            pilot = {
                "Authorization": f"Bearer {make_token(settings, str(uuid5(NAMESPACE_URL, 'iov-seed:tenant:pilot')))}"
            }
            cross = await client.get(f"/v1/devices/{device_id}/certificates", headers=pilot)
            check(
                cross.status_code in (403, 404),
                f"certificate tenant isolation -> {cross.status_code}",
            )
        finally:
            await client.delete(f"/v1/devices/{device_id}", headers=headers)


async def verify_command_replies(settings: Settings, tenant_id: str) -> None:
    """设备 mTLS 与网关 JWT 两条回执入口：关联、状态流转、去重、迟到与错误语义。"""
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    read_only = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        device_id = str(uuid4())
        created = await client.post(
            "/v1/devices",
            headers=headers,
            json={
                "deviceId": device_id,
                "deviceKey": f"verify-reply-{uuid4().hex[:8]}",
                "driverId": str(uuid5(NAMESPACE_URL, "iov-seed:driver:onvif")),
                "modelId": str(uuid5(NAMESPACE_URL, "iov-seed:dm:cam-4k")),
            },
        )
        if not check(created.status_code == 201, f"create reply device -> {created.status_code}"):
            return
        try:
            await client.post(f"/v1/devices/{device_id}/activate", headers=headers)
            issued = await client.post(
                f"/v1/devices/{device_id}/certificates",
                headers=headers,
                json={"keyType": "ec"},
            )
            issued_body = issued.json() if issued.status_code == 201 else {}
            if not check(
                issued.status_code == 201,
                f"issue reply device certificate -> {issued.status_code}",
            ):
                return
            cert_header = {"X-Client-Cert": quote(issued_body["certificatePem"], safe="")}

            created_cmd = await client.post(
                f"/v1/devices/{device_id}/commands",
                headers=headers,
                json={
                    "service": "reboot",
                    "params": {"delay": 0},
                    "timeoutMs": 5000,
                    "idempotencyKey": f"verify-reply-cmd-{uuid4().hex[:8]}",
                },
            )
            command_body = created_cmd.json() if created_cmd.status_code == 201 else {}
            command_id = command_body.get("commandId")
            if not check(created_cmd.status_code == 201, f"create reply command -> {created_cmd.status_code}"):
                return

            for reply_state, expected in (
                ("accepted", "ACKED"),
                ("running", "RUNNING"),
                ("succeeded", "SUCCEEDED"),
            ):
                response = await client.post(
                    "/v1/device-access/command-replies",
                    headers=cert_header,
                    json={
                        "commandId": command_id,
                        "state": reply_state,
                        "replyId": f"verify-{reply_state}-{uuid4().hex[:8]}",
                    },
                )
                body = response.json() if response.status_code == 200 else {}
                check(
                    response.status_code == 200
                    and body.get("state") == expected
                    and body.get("lateReply") is False
                    and body.get("duplicate") is False,
                    f"device reply {reply_state} -> {response.status_code}, state={body.get('state')}",
                )

            duplicate = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={
                    "commandId": command_id,
                    "state": "succeeded",
                    "replyId": "verify-duplicate-succeeded",
                },
            )
            duplicate_again = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={
                    "commandId": command_id,
                    "state": "succeeded",
                    "replyId": "verify-duplicate-succeeded",
                },
            )
            duplicate_again_body = duplicate_again.json() if duplicate_again.status_code == 200 else {}
            check(
                duplicate.status_code == 200
                and duplicate_again.status_code == 200
                and duplicate_again_body.get("duplicate") is True
                and duplicate_again_body.get("state") == "SUCCEEDED",
                f"duplicate reply -> {duplicate_again.status_code}, duplicate={duplicate_again_body.get('duplicate')}",
            )

            late = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={
                    "commandId": command_id,
                    "state": "failed",
                    "error": {"code": "VERIFY_LATE"},
                    "replyId": "verify-late-failed",
                },
            )
            late_body = late.json() if late.status_code == 200 else {}
            check(
                late.status_code == 200
                and late_body.get("lateReply") is True
                and late_body.get("state") == "SUCCEEDED",
                f"late reply keeps terminal state -> {late.status_code}, "
                f"late={late_body.get('lateReply')}, state={late_body.get('state')}",
            )

            read_back = await client.get(f"/v1/commands/{command_id}", headers=headers)
            check(
                read_back.status_code == 200 and read_back.json().get("state") == "SUCCEEDED",
                f"command state after replies -> {read_back.json().get('state')}",
            )

            reply_detail = await client.get(f"/v1/commands/{command_id}/replies", headers=headers)
            reply_detail_body = reply_detail.json() if reply_detail.status_code == 200 else {}
            replies = reply_detail_body.get("replies") or []
            attempts = reply_detail_body.get("attempts") or []
            check(
                reply_detail.status_code == 200
                and (reply_detail_body.get("command") or {}).get("state") == "SUCCEEDED",
                f"command reply detail -> {reply_detail.status_code}",
            )
            check(len(replies) >= 4, f"command reply detail replies -> {len(replies)}")
            check(
                any(item.get("lateReply") is True and item.get("appliedState") == "SUCCEEDED" for item in replies),
                "command reply detail keeps late reply terminal state",
            )
            check(len(attempts) >= 1, f"command reply detail attempts -> {len(attempts)}")

            key = f"verify-reply-key-{uuid4().hex[:8]}"
            key_cmd = await client.post(
                f"/v1/devices/{device_id}/commands",
                headers=headers,
                json={
                    "service": "reboot",
                    "params": {"delay": 1},
                    "timeoutMs": 5000,
                    "idempotencyKey": key,
                },
            )
            key_cmd_body = key_cmd.json() if key_cmd.status_code == 201 else {}
            by_key = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={"idempotencyKey": key, "state": "accepted"},
            )
            by_key_body = by_key.json() if by_key.status_code == 200 else {}
            check(
                by_key.status_code == 200
                and str(by_key_body.get("commandId")) == str(key_cmd_body.get("commandId"))
                and by_key_body.get("state") == "ACKED",
                f"reply associated by idempotencyKey -> {by_key.status_code}, state={by_key_body.get('state')}",
            )

            gateway_cmd = await client.post(
                f"/v1/devices/{device_id}/commands",
                headers=headers,
                json={
                    "service": "reboot",
                    "params": {"delay": 2},
                    "timeoutMs": 5000,
                    "idempotencyKey": f"verify-reply-gw-{uuid4().hex[:8]}",
                },
            )
            gateway_body = gateway_cmd.json() if gateway_cmd.status_code == 201 else {}
            gateway_cid = gateway_body.get("commandId")
            gateway_reply = await client.post(
                f"/v1/devices/{device_id}/commands/{gateway_cid}/replies",
                headers=headers,
                json={"state": "timeout"},
            )
            gateway_reply_body = gateway_reply.json() if gateway_reply.status_code == 200 else {}
            check(
                gateway_reply.status_code == 200 and gateway_reply_body.get("state") == "TIMEOUT",
                f"gateway reply timeout -> {gateway_reply.status_code}, state={gateway_reply_body.get('state')}",
            )
            gateway_denied = await client.post(
                f"/v1/devices/{device_id}/commands/{gateway_cid}/replies",
                headers=read_only,
                json={"state": "accepted"},
            )
            check(
                gateway_denied.status_code == 403,
                f"gateway reply requires command:reply -> {gateway_denied.status_code}",
            )
            mismatch = await client.post(
                f"/v1/devices/{device_id}/commands/{gateway_cid}/replies",
                headers=headers,
                json={"commandId": str(uuid4()), "state": "accepted"},
            )
            mismatch_body = mismatch.json() if mismatch.status_code == 400 else {}
            check(
                mismatch.status_code == 400 and mismatch_body.get("code") == "CMD_REPLY_INVALID",
                f"reply commandId mismatch -> {mismatch.status_code}, code={mismatch_body.get('code')}",
            )

            unknown = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={"commandId": str(uuid4()), "state": "accepted"},
            )
            unknown_body = unknown.json() if unknown.status_code == 404 else {}
            check(
                unknown.status_code == 404 and unknown_body.get("code") == "DEV_NOT_FOUND",
                f"unknown command reply -> {unknown.status_code}",
            )

            other_device = str(uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001"))
            other_cmd = await client.post(
                f"/v1/devices/{other_device}/commands",
                headers=headers,
                json={
                    "service": "calibrate",
                    "params": {"offset": 0.1},
                    "timeoutMs": 5000,
                    "idempotencyKey": f"verify-reply-other-{uuid4().hex[:8]}",
                },
            )
            other_body = other_cmd.json() if other_cmd.status_code == 201 else {}
            other_cid = other_body.get("commandId")
            cross = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={"commandId": other_cid, "state": "accepted"},
            )
            check(cross.status_code == 404, f"cross-device reply rejected -> {cross.status_code}")
            if other_cid:
                await client.post(
                    f"/v1/devices/{other_device}/commands/{other_cid}/cancel",
                    headers=headers,
                )

            missing_cert = await client.post(
                "/v1/device-access/command-replies",
                json={"commandId": command_id, "state": "accepted"},
            )
            check(missing_cert.status_code == 401, f"reply missing cert -> {missing_cert.status_code}")
            invalid_state = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={"commandId": command_id, "state": "bogus"},
            )
            check(
                invalid_state.status_code == 400,
                f"invalid reply state rejected -> {invalid_state.status_code}",
            )
            missing_identifiers = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={"state": "accepted"},
            )
            missing_identifiers_body = missing_identifiers.json() if missing_identifiers.status_code == 400 else {}
            check(
                missing_identifiers.status_code == 400 and missing_identifiers_body.get("code") == "CMD_REPLY_INVALID",
                f"reply without commandId/idempotencyKey -> {missing_identifiers.status_code}, "
                f"code={missing_identifiers_body.get('code')}",
            )
            future = await client.post(
                "/v1/device-access/command-replies",
                headers=cert_header,
                json={
                    "commandId": command_id,
                    "state": "accepted",
                    "deviceTs": (
                        datetime.now(UTC) + timedelta(seconds=settings.command_reply_clock_skew_s + 60)
                    ).isoformat(),
                },
            )
            check(
                future.status_code == 400,
                f"reply deviceTs clock skew rejected -> {future.status_code}",
            )
        finally:
            await client.delete(f"/v1/devices/{device_id}", headers=headers)

    # 回执明细与迟到标记必须真实落库，供对账与审计追溯
    db = Postgres(settings)
    await db.connect()
    try:
        rows = await db.fetch(
            """
            SELECT reply_state, applied_state, late_reply
            FROM command_reply
            WHERE tenant_id=$1 AND command_id=$2
            """,
            UUID(tenant_id),
            UUID(str(command_id)),
        )
        late_rows = [row for row in rows if row["late_reply"]]
        late_states = {row["reply_state"] for row in late_rows}
        check(
            len(rows) == 5,
            f"command_reply persistence -> rows={len(rows)}, states={[row['reply_state'] for row in rows]}",
        )
        check(
            late_states == {"succeeded", "failed"} and all(row["applied_state"] == "SUCCEEDED" for row in late_rows),
            f"late reply detail -> late={sorted(late_states)}, applied={[row['applied_state'] for row in late_rows]}",
        )
        command_row = await db.fetchrow(
            "SELECT state, late_reply FROM command WHERE tenant_id=$1 AND command_id=$2",
            UUID(tenant_id),
            UUID(str(command_id)),
        )
        check(
            command_row is not None and command_row["state"] == "SUCCEEDED" and bool(command_row["late_reply"]),
            f"command late_reply flag -> state={command_row['state'] if command_row else None}, "
            f"late={command_row['late_reply'] if command_row else None}",
        )
    except Exception as exc:  # noqa: BLE001 - 校验失败需进入结果汇总而不是中断脚本
        check(False, f"command_reply persistence -> {type(exc).__name__}: {exc}")
    finally:
        await db.close()


async def verify_edge_agent(settings: Settings, tenant_id: str) -> None:
    """边缘代理：本地归一/单位换算/时钟偏差、阈值告警、断网缓存与有序补传去重。"""
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    readonly = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    device_id = str(uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001"))
    edge_id = f"verify-edge-{uuid4().hex[:8]}"
    telemetry_id = str(uuid4())
    recovery_id = str(uuid4())
    sent_ids: set[str] = set()
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        try:
            registered = await client.put(
                f"/v1/edges/{edge_id}",
                headers=headers,
                json={
                    "name": "verify-edge-agent",
                    "cellId": settings.cell_id or "cell-a",
                    "thresholdRules": [
                        {
                            "field": "temperature",
                            "op": "gt",
                            "threshold": 37.5,
                            "code": "edge.overheat",
                            "level": "critical",
                        }
                    ],
                },
            )
            registered_body = registered.json() if registered.status_code == 200 else {}
            check(
                registered.status_code == 200 and len(registered_body.get("thresholdRules") or []) == 1,
                f"edge register -> {registered.status_code}, rules={len(registered_body.get('thresholdRules') or [])}",
            )

            now_ms = int(time.time() * 1000)
            hot = await client.post(
                f"/v1/edges/{edge_id}/ingest",
                headers=headers,
                json={
                    "deviceId": device_id,
                    "raw": {
                        "temperature": 100.4,
                        "humidity": 41,
                        "deviceTs": now_ms - 600_000,
                    },
                    "units": {"temperature": "F"},
                    "eventId": telemetry_id,
                },
            )
            hot_body = hot.json() if hot.status_code == 200 else {}
            hot_events = hot_body.get("events") or []
            sent_ids |= {str(item.get("eventId")) for item in hot_events}
            check(
                hot.status_code == 200 and hot_body.get("stored", 0) >= 2 and hot_body.get("duplicates") == 0,
                f"edge ingest normalize -> {hot.status_code}, stored={hot_body.get('stored')}",
            )
            check(
                abs(float(hot_body.get("events", [{}])[0].get("payload", {}).get("temperature", 0)) - 38.0) < 0.01
                and hot_body.get("units", {}).get("temperature") == "C"
                and hot_body.get("conversions", {}).get("temperature", {}).get("to") == "C",
                f"edge unit conversion F->C -> {hot_body.get('conversions')}",
            )
            check(
                abs(float(hot_body.get("skewSeconds") or 0)) > 300 and bool(hot_body.get("deviceTs", "").endswith("Z")),
                f"edge device time normalize -> deviceTs={hot_body.get('deviceTs')}, "
                f"skew={hot_body.get('skewSeconds')}",
            )
            levels = {
                (item.get("eventKey"), item.get("alarmState"), item.get("level"))
                for item in hot_events
                if item.get("eventType") == "alarm"
            }
            check(
                ("edge.overheat", "ACTIVE", "critical") in levels and ("clock_skew", "ACTIVE", "warning") in levels,
                f"edge local threshold alarms -> {sorted(levels)}",
            )

            duplicate = await client.post(
                f"/v1/edges/{edge_id}/ingest",
                headers=headers,
                json={
                    "deviceId": device_id,
                    "raw": {"temperature": 100.4, "humidity": 41},
                    "units": {"temperature": "F"},
                    "eventId": telemetry_id,
                },
            )
            duplicate_body = duplicate.json() if duplicate.status_code == 200 else {}
            check(
                duplicate.status_code == 200
                and duplicate_body.get("stored") == 0
                and duplicate_body.get("duplicates", 0) >= 1,
                f"edge spool dedupe -> stored={duplicate_body.get('stored')}, "
                f"duplicates={duplicate_body.get('duplicates')}",
            )

            recovery = await client.post(
                f"/v1/edges/{edge_id}/ingest",
                headers=headers,
                json={
                    "deviceId": device_id,
                    "raw": {"temperature": 20.5, "humidity": 40, "deviceTs": now_ms},
                    "eventId": recovery_id,
                },
            )
            recovery_body = recovery.json() if recovery.status_code == 200 else {}
            recovery_events = recovery_body.get("events") or []
            sent_ids |= {str(item.get("eventId")) for item in recovery_events}
            cleared = {
                (item.get("eventKey"), item.get("alarmState"))
                for item in recovery_events
                if item.get("eventType") == "alarm"
            }
            check(
                recovery.status_code == 200
                and ("edge.overheat", "CLEARED") in cleared
                and ("clock_skew", "CLEARED") in cleared,
                f"edge threshold clear -> {sorted(cleared)}",
            )

            offline = await client.post(
                f"/v1/edges/{edge_id}/flush",
                headers=headers,
                json={"online": False},
            )
            offline_body = offline.json() if offline.status_code == 200 else {}
            check(
                offline.status_code == 200
                and offline_body.get("offline") is True
                and offline_body.get("sent") == 0
                and offline_body.get("remaining", 0) >= 2,
                f"edge offline spool retained -> remaining={offline_body.get('remaining')}",
            )
            pending = int(offline_body.get("remaining") or 0)

            online = await client.post(
                f"/v1/edges/{edge_id}/flush",
                headers=headers,
                json={"online": True, "batch": 100},
            )
            online_body = online.json() if online.status_code == 200 else {}
            check(
                online.status_code == 200
                and online_body.get("sent") == pending
                and online_body.get("remaining") == 0
                and online_body.get("ordered") is True,
                f"edge ordered replay -> sent={online_body.get('sent')}, remaining={online_body.get('remaining')}",
            )
            again = await client.post(
                f"/v1/edges/{edge_id}/flush",
                headers=headers,
                json={"online": True},
            )
            again_body = again.json() if again.status_code == 200 else {}
            check(
                again.status_code == 200 and again_body.get("sent") == 0 and again_body.get("remaining") == 0,
                f"edge replay idempotent -> sent={again_body.get('sent')}",
            )

            status = await client.get(f"/v1/edges/{edge_id}/status", headers=headers)
            status_body = status.json() if status.status_code == 200 else {}
            check(
                status.status_code == 200 and status_body.get("spoolCount") == 0,
                f"edge status -> {status.status_code}, spool={status_body.get('spoolCount')}",
            )
            denied = await client.post(
                f"/v1/edges/{edge_id}/flush",
                headers=readonly,
                json={"online": True},
            )
            check(denied.status_code == 403, f"edge replay requires permission -> {denied.status_code}")

            if sent_ids:
                ids = ", ".join(f"'{item}'" for item in sorted(sent_ids))
                response = await client.post(
                    settings.clickhouse_url + "/",
                    params={
                        "query": f"SELECT count() AS c FROM iov.event WHERE event_id IN ({ids})",
                        "default_format": "JSON",
                    },
                )
                rows = response.json().get("data", []) if response.status_code == 200 else []
                count = int(rows[0]["c"]) if rows else 0
                check(
                    response.status_code == 200 and count == len(sent_ids),
                    f"edge replay persisted -> {count}/{len(sent_ids)} events",
                )
        finally:
            await client.delete(f"/v1/edges/{edge_id}", headers=headers)


async def verify_gateways(settings: Settings, tenant_id: str) -> None:
    """南向协议网关：配置校验、生命周期、点位映射、六类协议编解码与错误码。"""
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    read_only = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    pilot = {"Authorization": f"Bearer {make_token(settings, str(uuid5(NAMESPACE_URL, 'iov-seed:tenant:pilot')))}"}
    suffix = uuid4().hex[:8]
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        devices = await client.get("/v1/devices", headers=headers, params={"limit": 50})
        items = devices.json().get("items", []) if devices.status_code == 200 else []
        device = next(
            (item for item in items if item.get("deviceKey") == "dev-th-0001"),
            items[0] if items else None,
        )
        if not check(bool(device), f"gateway seed device -> {devices.status_code}"):
            return
        device_key = str(device["deviceKey"])
        specs = {
            "MQTT": {"host": "127.0.0.1", "port": 1883, "simulate": True},
            "HTTP": {"simulate": True},
            "TCP": {"host": "127.0.0.1", "port": 19000, "simulate": True},
            "GB28181": {"host": "127.0.0.1", "port": 15060, "simulate": True},
            "MODBUS": {
                "host": "127.0.0.1",
                "port": 1502,
                "deviceKey": device_key,
                "simulate": True,
            },
            "OPC_UA": {
                "host": "127.0.0.1",
                "port": 14840,
                "deviceKey": device_key,
                "simulate": True,
            },
        }
        gateway_ids: dict[str, str] = {}
        try:
            for protocol, config in specs.items():
                response = await client.post(
                    "/v1/gateways",
                    headers=headers,
                    json={
                        "name": f"verify-gw-{protocol.lower()}-{suffix}",
                        "protocol": protocol,
                        "config": config,
                        "description": "verify gateway",
                    },
                )
                body = response.json() if response.status_code == 201 else {}
                check(
                    response.status_code == 201 and bool(body.get("gatewayId")),
                    f"create gateway {protocol} -> {response.status_code}",
                )
                if body.get("gatewayId"):
                    gateway_ids[protocol] = body["gatewayId"]
            if "MQTT" not in gateway_ids:
                return

            unsupported = await client.post(
                "/v1/gateways",
                headers=headers,
                json={"name": f"verify-gw-bad-{suffix}", "protocol": "FTP", "config": {}},
            )
            check(
                unsupported.status_code == 400 and unsupported.json().get("code") == "GW_PROTOCOL_UNSUPPORTED",
                f"unsupported gateway protocol -> {unsupported.status_code}",
            )
            missing_host = await client.post(
                "/v1/gateways",
                headers=headers,
                json={
                    "name": f"verify-gw-nohost-{suffix}",
                    "protocol": "MQTT",
                    "config": {"port": 1883},
                },
            )
            check(
                missing_host.status_code == 422 and missing_host.json().get("code") == "GW_CONFIG_INVALID",
                f"invalid gateway config -> {missing_host.status_code}",
            )
            missing_device = await client.post(
                "/v1/gateways",
                headers=headers,
                json={
                    "name": f"verify-gw-nodev-{suffix}",
                    "protocol": "MODBUS",
                    "config": {"simulate": True},
                },
            )
            check(
                missing_device.status_code == 422,
                f"modbus gateway requires deviceKey -> {missing_device.status_code}",
            )
            duplicate = await client.post(
                "/v1/gateways",
                headers=headers,
                json={
                    "name": f"verify-gw-mqtt-{suffix}",
                    "protocol": "MQTT",
                    "config": specs["MQTT"],
                },
            )
            check(
                duplicate.status_code == 409 and duplicate.json().get("code") == "GW_DUPLICATE",
                f"duplicate gateway name -> {duplicate.status_code}",
            )
            denied = await client.post(
                "/v1/gateways",
                headers=read_only,
                json={"name": f"verify-gw-ro-{suffix}", "protocol": "HTTP", "config": {}},
            )
            check(denied.status_code == 403, f"gateway write requires permission -> {denied.status_code}")
            cross = await client.get(f"/v1/gateways/{gateway_ids['MQTT']}", headers=pilot)
            check(cross.status_code == 404, f"gateway tenant isolation -> {cross.status_code}")

            point_specs = {
                "MQTT": ("temperature", "temperature", "float", {}),
                "HTTP": ("temperature", "temperature", "float", {}),
                "TCP": ("temperature", "temperature", "float", {}),
                "GB28181": ("method", "sipMethod", "string", {}),
                "MODBUS": ("40001", "temperature", "float", {"count": 2}),
                "OPC_UA": ("ns=2;s=Temperature", "temperature", "float", {}),
            }
            frames = {
                "MQTT": {
                    "topic": f"v1/{tenant_id}/device/{device_key}/up",
                    "payload": {"temperature": 21.5},
                },
                "HTTP": {"deviceKey": device_key, "payload": {"temperature": 22.5}},
                "TCP": {
                    "encoding": "base64",
                    "data": base64.b64encode(
                        struct.pack(
                            ">I",
                            len(json.dumps({"deviceKey": device_key, "payload": {"temperature": 23.5}}).encode()),
                        )
                        + json.dumps({"deviceKey": device_key, "payload": {"temperature": 23.5}}).encode()
                    ).decode(),
                },
                "GB28181": {
                    "message": (
                        "REGISTER sip:34020000002000000001@127.0.0.1 SIP/2.0\r\n"
                        f"From: <sip:{device_key}@127.0.0.1>;tag=1\r\n"
                        f"To: <sip:{device_key}@127.0.0.1>\r\n"
                        "Call-ID: verify-register\r\nCSeq: 1 REGISTER\r\nContent-Length: 0\r\n\r\n"
                    )
                },
                "MODBUS": {"deviceKey": device_key, "registers": {"40001": 24.5}},
                "OPC_UA": {
                    "deviceKey": device_key,
                    "nodes": {"ns=2;s=Temperature": 25.5},
                },
            }
            for protocol, gateway_id in gateway_ids.items():
                source, target, data_type, metadata = point_specs[protocol]
                point = await client.post(
                    f"/v1/gateways/{gateway_id}/points",
                    headers=headers,
                    json={
                        "deviceKey": device_key,
                        "source": source,
                        "target": target,
                        "dataType": data_type,
                        "metadata": metadata,
                    },
                )
                check(
                    point.status_code == 201,
                    f"gateway point {protocol} -> {point.status_code}",
                )
                started = await client.post(f"/v1/gateways/{gateway_id}/start", headers=headers)
                started_body = started.json() if started.status_code == 200 else {}
                check(
                    started.status_code == 200 and started_body.get("status") == "RUNNING",
                    f"start gateway {protocol} -> {started.status_code}",
                )
                health = await client.get(f"/v1/gateways/{gateway_id}/health", headers=headers)
                health_body = health.json() if health.status_code == 200 else {}
                check(
                    health.status_code == 200 and health_body.get("status") == "CONNECTED",
                    f"gateway {protocol} health -> {health_body.get('status')}",
                )
                uplink = await client.post(
                    f"/v1/gateways/{gateway_id}/uplink",
                    headers=headers,
                    json={"deviceKey": device_key, "frame": frames[protocol]},
                )
                uplink_body = uplink.json() if uplink.status_code == 200 else {}
                check(
                    uplink.status_code == 200
                    and uplink_body.get("deviceKey") == device_key
                    and target in (uplink_body.get("decoded") or {}),
                    f"gateway uplink {protocol} -> {uplink.status_code}, decoded={uplink_body.get('decoded')}",
                )
                downlink = await client.post(
                    f"/v1/gateways/{gateway_id}/downlink",
                    headers=headers,
                    json={
                        "deviceKey": device_key,
                        "service": "set",
                        "params": {target: 20},
                    },
                )
                downlink_body = downlink.json() if downlink.status_code == 200 else {}
                check(
                    downlink.status_code == 200 and downlink_body.get("encoded") is not None,
                    f"gateway downlink {protocol} -> {downlink.status_code}",
                )
                if protocol == "MQTT":
                    again = await client.post(f"/v1/gateways/{gateway_id}/start", headers=headers)
                    check(
                        again.status_code == 409 and again.json().get("code") == "GW_ALREADY_RUNNING",
                        f"gateway repeated start -> {again.status_code}",
                    )
                    duplicate_point = await client.post(
                        f"/v1/gateways/{gateway_id}/points",
                        headers=headers,
                        json={
                            "deviceKey": device_key,
                            "source": source,
                            "target": target,
                            "dataType": data_type,
                        },
                    )
                    check(
                        duplicate_point.status_code == 422,
                        f"gateway duplicate point -> {duplicate_point.status_code}",
                    )
                    tcp_id = gateway_ids.get("TCP", gateway_id)
                    bad_frame = await client.post(
                        f"/v1/gateways/{tcp_id}/uplink",
                        headers=headers,
                        json={
                            "deviceKey": device_key,
                            "frame": {
                                "encoding": "base64",
                                "data": base64.b64encode(b"not-a-frame").decode(),
                            },
                        },
                    )
                    check(
                        bad_frame.status_code == 422 and bad_frame.json().get("code") == "GW_DECODE_FAILED",
                        f"gateway bad frame -> {bad_frame.status_code}",
                    )
                    no_device = await client.post(
                        f"/v1/gateways/{gateway_id}/downlink",
                        headers=headers,
                        json={"service": "set", "params": {}},
                    )
                    check(
                        no_device.status_code == 422 and no_device.json().get("code") == "GW_ENCODE_FAILED",
                        f"gateway downlink missing device -> {no_device.status_code}",
                    )
                    connections = await client.get(f"/v1/gateways/{gateway_id}/connections", headers=headers)
                    connection_keys = (
                        {item.get("deviceKey") for item in (connections.json().get("items") or [])}
                        if connections.status_code == 200
                        else set()
                    )
                    check(
                        device_key in connection_keys,
                        f"gateway connection registry -> {connection_keys}",
                    )
            if "TCP" in gateway_ids:
                running_delete = await client.delete(f"/v1/gateways/{gateway_ids['TCP']}", headers=headers)
                check(
                    running_delete.status_code == 409 and running_delete.json().get("code") == "GW_INVALID_STATE",
                    f"delete running gateway -> {running_delete.status_code}",
                )
        finally:
            for gateway_id in gateway_ids.values():
                await client.post(f"/v1/gateways/{gateway_id}/stop", headers=headers)
                await client.delete(f"/v1/gateways/{gateway_id}", headers=headers)


async def verify_direct_ingest(settings: Settings, tenant_id: str) -> None:
    """平台直收设备数据：HTTP 上报、设备鉴权、报文归一、幂等、错误码与 MQTT 入口。"""
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    suffix = uuid4().hex[:8]
    from aiokafka import AIOKafkaConsumer

    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        devices = await client.get("/v1/devices", headers=headers, params={"limit": 50})
        items = devices.json().get("items", []) if devices.status_code == 200 else []
        device = next((item for item in items if item.get("deviceKey") == "dev-th-0001"), None)
        retired = next((item for item in items if item.get("deviceKey") == "dev-th-0004"), None)
        if not check(
            bool(device) and bool(retired),
            f"direct ingest seed devices -> {devices.status_code}",
        ):
            return
        device_key = str(device["deviceKey"])
        device_id = str(device["deviceId"])
        secret = f"secret:{device_key}"
        retired_key = str(retired["deviceKey"])
        auth_headers = {
            "X-Device-Key": device_key,
            "X-Device-Secret": secret,
            "X-Tenant-Id": tenant_id,
        }

        models = await client.get("/v1/device-models", headers=headers, params={"limit": 100})
        model_items = models.json().get("items", []) if models.status_code == 200 else []
        model = next(
            (item for item in model_items if item.get("modelId") == device.get("modelId")),
            None,
        )
        device_type = str((model or {}).get("deviceType") or "sensor")

        consumer = AIOKafkaConsumer(
            "iov.raw",
            bootstrap_servers=settings.kafka_brokers.split(","),
            group_id=f"verify-ingest-{suffix}",
            auto_offset_reset="latest",
            enable_auto_commit=False,
        )
        await consumer.start()
        try:
            for _ in range(50):
                if consumer.assignment():
                    break
                await asyncio.sleep(0.1)
            await consumer.seek_to_end(*consumer.assignment())

            event_id = str(uuid4())
            now = datetime.now(UTC)
            message = {
                "eventId": event_id,
                "eventType": "telemetry",
                "eventKey": "sensor.mapping",
                "level": "info",
                "deviceTs": now.isoformat(),
                "rawCode": "verify",
                "payload": {"temperature": 36.6, "humidity": 55},
            }
            accepted = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [message]},
            )
            accepted_body = accepted.json() if accepted.status_code == 202 else {}
            check(
                accepted.status_code == 202
                and accepted_body.get("accepted") == 1
                and accepted_body.get("channel") == "http",
                f"direct ingest http accepted -> {accepted.status_code} {accepted_body}",
            )

            raw_record: dict[str, Any] | None = None
            deadline = time.time() + 20
            while time.time() < deadline:
                try:
                    record = await asyncio.wait_for(consumer.getone(), timeout=5)
                except TimeoutError:
                    continue
                try:
                    candidate = json.loads(record.value)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                if candidate.get("eventId") == event_id:
                    raw_record = candidate
                    break
            check(
                raw_record is not None
                and raw_record.get("tenantId") == tenant_id
                and raw_record.get("deviceId") == device_id
                and raw_record.get("eventType") == "telemetry"
                and raw_record.get("level") == "info"
                and raw_record.get("payload", {}).get("temperature") == 36.6,
                f"direct ingest raw envelope -> {raw_record}",
            )

            duplicate = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [message]},
            )
            duplicate_body = duplicate.json() if duplicate.status_code == 202 else {}
            check(
                duplicate.status_code == 202
                and duplicate_body.get("accepted") == 0
                and duplicate_body.get("duplicates") == 1,
                f"direct ingest idempotent -> {duplicate.status_code} {duplicate_body}",
            )

            wrong_secret = await client.post(
                "/v1/ingest/http/messages",
                headers={**auth_headers, "X-Device-Secret": "wrong"},
                json={"messages": [message]},
            )
            check(
                wrong_secret.status_code == 401 and wrong_secret.json().get("code") == "AUTH_INVALID_TOKEN",
                f"direct ingest bad secret -> {wrong_secret.status_code}",
            )
            missing_secret = await client.post(
                "/v1/ingest/http/messages",
                headers={"X-Device-Key": device_key, "X-Tenant-Id": tenant_id},
                json={"messages": [message]},
            )
            check(
                missing_secret.status_code == 401 and missing_secret.json().get("code") == "AUTH_INVALID_TOKEN",
                f"direct ingest missing credential -> {missing_secret.status_code}",
            )
            cross_tenant = await client.post(
                "/v1/ingest/http/messages",
                headers={
                    "X-Device-Key": device_key,
                    "X-Device-Secret": secret,
                    "X-Tenant-Id": str(uuid5(NAMESPACE_URL, "iov-seed:tenant:pilot")),
                },
                json={"messages": [message]},
            )
            check(
                cross_tenant.status_code == 401 and cross_tenant.json().get("code") == "AUTH_INVALID_TOKEN",
                f"direct ingest tenant mismatch -> {cross_tenant.status_code}",
            )
            retired_resp = await client.post(
                "/v1/ingest/http/messages",
                headers={
                    "X-Device-Key": retired_key,
                    "X-Device-Secret": f"secret:{retired_key}",
                    "X-Tenant-Id": tenant_id,
                },
                json={"messages": [message]},
            )
            check(
                retired_resp.status_code == 409 and retired_resp.json().get("code") == "DEV_INVALID_STATE",
                f"direct ingest retired device -> {retired_resp.status_code}",
            )
            tenant_conflict = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={
                    "messages": [
                        {
                            **message,
                            "eventId": str(uuid4()),
                            "tenantId": str(uuid5(NAMESPACE_URL, "iov-seed:tenant:pilot")),
                        }
                    ]
                },
            )
            check(
                tenant_conflict.status_code == 403 and tenant_conflict.json().get("code") == "TENANT_MISMATCH",
                f"direct ingest message tenant conflict -> {tenant_conflict.status_code}",
            )
            device_conflict = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [{**message, "eventId": str(uuid4()), "deviceId": str(uuid4())}]},
            )
            check(
                device_conflict.status_code == 403 and device_conflict.json().get("code") == "FORBIDDEN",
                f"direct ingest message device conflict -> {device_conflict.status_code}",
            )
            bad_payload = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [{"eventType": "telemetry", "payload": {}}]},
            )
            check(
                bad_payload.status_code == 422 and bad_payload.json().get("code") == "EVT_SCHEMA_INVALID",
                f"direct ingest empty payload -> {bad_payload.status_code}",
            )
            bad_json = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                content=b"{not-json",
            )
            check(
                bad_json.status_code == 400 and bad_json.json().get("code") == "INVALID_ARGUMENT",
                f"direct ingest malformed json -> {bad_json.status_code}",
            )
            max_batch = int(settings.ingest_max_batch)
            too_many = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [{"payload": {"temperature": 1}} for _ in range(max_batch + 1)]},
            )
            check(
                too_many.status_code == 422 and too_many.json().get("code") == "EVT_SCHEMA_INVALID",
                f"direct ingest batch limit -> {too_many.status_code}",
            )
            future_ts = (datetime.now(UTC) + timedelta(hours=1)).isoformat()
            clock_skew = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [{**message, "eventId": str(uuid4()), "deviceTs": future_ts}]},
            )
            check(
                clock_skew.status_code == 422 and clock_skew.json().get("code") == "EVT_SCHEMA_INVALID",
                f"direct ingest clock skew -> {clock_skew.status_code}",
            )
            oversized = await client.post(
                "/v1/ingest/http/messages",
                headers=auth_headers,
                json={"messages": [{"payload": {"blob": "x" * (settings.ingest_max_body_bytes + 1024)}}]},
            )
            check(
                oversized.status_code == 413 and oversized.json().get("code") == "EVT_PAYLOAD_TOO_LARGE",
                f"direct ingest body limit -> {oversized.status_code}",
            )

            stats = await client.get("/v1/ingest/stats", headers=headers)
            stats_body = stats.json() if stats.status_code == 200 else {}
            check(
                stats.status_code == 200
                and int(stats_body.get("httpAccepted", 0)) >= 1
                and "mqttDropped" in stats_body,
                f"direct ingest stats -> {stats.status_code} {stats_body}",
            )
            no_auth_stats = await client.get("/v1/ingest/stats")
            check(
                no_auth_stats.status_code == 401,
                f"direct ingest stats requires auth -> {no_auth_stats.status_code}",
            )

            from iov_sdk.infra.redis import RedisStore
            from iov_sdk.modules.ingest.service import INGEST_QPS_KEY

            redis_store = RedisStore(settings)
            await redis_store.connect()
            qps_limit = int((device.get("labels") or {}).get("ingestQps") or settings.ingest_device_qps)
            window = int(time.time())
            limit_keys = [f"{INGEST_QPS_KEY}:{tenant_id}:{device_id}:{window + offset}" for offset in range(3)]
            try:
                for key in limit_keys:
                    await redis_store.client.set(key, qps_limit, ex=10)
                limited = await client.post(
                    "/v1/ingest/http/messages",
                    headers=auth_headers,
                    json={"messages": [{**message, "eventId": str(uuid4())}]},
                )
                check(
                    limited.status_code == 429
                    and limited.json().get("code") == "SCALE_BACKPRESSURE"
                    and "retry-after" in limited.headers,
                    f"direct ingest rate limit -> {limited.status_code} {limited.text}",
                )
            finally:
                for key in limit_keys:
                    await redis_store.delete(key)
                await redis_store.close()

            hook_headers = {"X-Ingest-Token": settings.ingest_internal_token} if settings.ingest_internal_token else {}
            allow = await client.post(
                "/v1/ingest/mqtt/auth",
                headers=hook_headers,
                json={"username": f"{tenant_id}:{device_key}", "password": secret},
            )
            check(
                allow.status_code == 200 and allow.json().get("result") == "allow",
                f"direct ingest mqtt auth allow -> {allow.status_code} {allow.text}",
            )
            deny = await client.post(
                "/v1/ingest/mqtt/auth",
                headers=hook_headers,
                json={"username": f"{tenant_id}:{device_key}", "password": "wrong"},
            )
            check(
                deny.status_code == 200 and deny.json().get("result") == "deny",
                f"direct ingest mqtt auth deny -> {deny.status_code} {deny.text}",
            )
            topic = f"{settings.mqtt_topic_prefix}/{tenant_id}/{device_type}/{device_id}/up"
            acl_allow = await client.post(
                "/v1/ingest/mqtt/acl",
                headers=hook_headers,
                json={
                    "username": f"{tenant_id}:{device_key}",
                    "topic": topic,
                    "action": "publish",
                },
            )
            check(
                acl_allow.status_code == 200 and acl_allow.json().get("result") == "allow",
                f"direct ingest mqtt acl allow -> {acl_allow.status_code} {acl_allow.text}",
            )
            acl_deny = await client.post(
                "/v1/ingest/mqtt/acl",
                headers=hook_headers,
                json={
                    "username": f"{tenant_id}:{device_key}",
                    "topic": f"{settings.mqtt_topic_prefix}/{tenant_id}/{device_type}/{uuid4()}/up",
                    "action": "publish",
                },
            )
            check(
                acl_deny.status_code == 200 and acl_deny.json().get("result") == "deny",
                f"direct ingest mqtt acl deny -> {acl_deny.status_code} {acl_deny.text}",
            )

            if settings.mqtt_enabled:
                import paho.mqtt.client as mqtt

                connected = False
                deadline = time.time() + 15
                while time.time() < deadline:
                    state = await client.get("/v1/ingest/stats", headers=headers)
                    state_body = state.json() if state.status_code == 200 else {}
                    if state_body.get("mqttConnected"):
                        connected = True
                        break
                    await asyncio.sleep(0.5)
                check(connected, "direct ingest mqtt bridge connected")

                before = await client.get("/v1/ingest/stats", headers=headers)
                before_accepted = int((before.json() if before.status_code == 200 else {}).get("mqttAccepted", 0))
                mqtt_event = str(uuid4())
                client_id = f"verify-mqtt-{suffix}"
                mqtt_client = mqtt.Client(
                    callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                    client_id=client_id,
                    protocol=mqtt.MQTTv311,
                )
                mqtt_client.username_pw_set(f"{tenant_id}:{device_key}", secret)
                published = False
                try:
                    mqtt_client.connect(settings.mqtt_host, settings.mqtt_port, keepalive=15)
                    mqtt_client.loop_start()
                    try:
                        info = mqtt_client.publish(
                            topic,
                            json.dumps(
                                {
                                    "eventId": mqtt_event,
                                    "eventType": "telemetry",
                                    "payload": {"temperature": 31.2},
                                }
                            ),
                            qos=1,
                        )
                        info.wait_for_publish(timeout=10)
                        published = True
                    finally:
                        mqtt_client.disconnect()
                        mqtt_client.loop_stop()
                except (OSError, ValueError, RuntimeError) as exc:
                    check(False, f"direct ingest mqtt publish -> {exc}")

                after_accepted = before_accepted
                deadline = time.time() + 15
                while published and time.time() < deadline:
                    stats_resp = await client.get("/v1/ingest/stats", headers=headers)
                    stats_now = stats_resp.json() if stats_resp.status_code == 200 else {}
                    after_accepted = int(stats_now.get("mqttAccepted", 0))
                    if after_accepted > before_accepted:
                        break
                    await asyncio.sleep(0.5)
                check(
                    published and after_accepted > before_accepted,
                    f"direct ingest mqtt bridge accepted -> {before_accepted}->{after_accepted}",
                )
        finally:
            await consumer.stop()


def _driver_manifest(
    driver_key: str,
    *,
    version: str = "1.0.0",
    entrypoint: str = "echo_driver.py",
    cpu: str = "0.5",
    memory: str = "512Mi",
    network_allow: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "driverId": driver_key,
        "version": version,
        "protocol": "MOCK",
        "entrypoint": entrypoint,
        "runtime": "oci://registry.local/iov/verify-runtime:1.0.0",
        "ipcVersion": "1.0",
        "resources": {"cpu": cpu, "memory": memory},
        "network": {"allow": network_allow or []},
        "deviceAccess": {"serial": [], "usb": []},
        "compatibility": {"platform": ">=4.2.0", "models": []},
    }


def _sign_driver_manifest(manifest: dict[str, Any], key: str) -> dict[str, Any]:
    import hashlib
    import hmac

    body = {item: value for item, value in manifest.items() if item != "signature"}
    canonical = json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    value = hmac.new(key.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    return {**manifest, "signature": {"alg": "hmac-sha256", "value": value}}


async def _wait_driver_instance(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    instance_id: str,
    *,
    states: set[str],
    min_restarts: int = 0,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        response = await client.get(f"/v1/driver-instances/{instance_id}", headers=headers)
        last = response.json() if response.status_code == 200 else {}
        if last.get("state") in states and int(last.get("restartCount", 0)) >= min_restarts:
            return last
        await asyncio.sleep(0.5)
    return last


async def _wait_device_status(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    device_id: str,
    *,
    status: str,
    timeout_s: float = 20.0,
) -> str:
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        response = await client.get(f"/v1/devices/{device_id}", headers=headers)
        last = str((response.json() if response.status_code == 200 else {}).get("status") or "")
        if last == status:
            return last
        await asyncio.sleep(0.5)
    return last


async def _wait_device_event(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    device_id: str,
    *,
    event_key: str,
    timeout_s: float = 20.0,
) -> bool:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        response = await client.get(f"/v1/devices/{device_id}/events?eventType=telemetry&limit=50", headers=headers)
        items = response.json().get("items") or [] if response.status_code == 200 else []
        if any(str(item.get("eventKey")) == event_key for item in items):
            return True
        await asyncio.sleep(0.5)
    return False


async def _wait_device_alarm(
    client: httpx.AsyncClient,
    headers: dict[str, str],
    device_id: str,
    *,
    code: str,
    state: str,
    timeout_s: float = 20.0,
) -> str:
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        response = await client.get(f"/v1/alarms?deviceId={device_id}&limit=50", headers=headers)
        items = response.json().get("items") or [] if response.status_code == 200 else []
        matched = [item for item in items if str(item.get("code")) == code]
        if matched:
            last = str(matched[0].get("state") or "")
            if last == state:
                return last
        await asyncio.sleep(0.5)
    return last


async def _verify_restart_counting_and_circuit() -> None:
    """启动失败必须计入 restart_count；熔断半开后健康恢复应回到 CLOSED。"""
    from iov_sdk.modules.sandbox.backend import RuntimeStatus, SandboxLimits, SandboxSpec
    from iov_sdk.modules.sandbox.supervisor import (
        CircuitState,
        DriverCircuit,
        DriverInstanceState,
        SandboxSupervisor,
        SupervisorConfig,
    )

    circuit = DriverCircuit(threshold=2, open_seconds=0.0, recovery_seconds=0.0)
    circuit.record_failure()
    circuit.record_failure()
    check(circuit.state is CircuitState.OPEN, "熔断阈值达到后进入 OPEN")
    check(circuit.allow() and circuit.state is CircuitState.HALF_OPEN, "OPEN 窗口后放行 HALF_OPEN 探测")
    check(
        circuit.record_success() is CircuitState.CLOSED,
        "HALF_OPEN 健康保持后恢复 CLOSED",
    )

    class _FailingBackend:
        name = "verify-failing"

        def __init__(self) -> None:
            self.attempts = 0

        async def pull(self, reference: Any, expected_digest: Any) -> str:
            return ""

        async def local_image_digest(self, reference: Any, expected_digest: Any = None) -> str:
            return ""

        async def create(self, spec: Any) -> str:
            self.attempts += 1
            raise RuntimeError("sandbox create failed")

        async def start(self, container_id: str) -> None:
            return None

        async def stop(self, container_id: str, *, timeout_s: float = 10.0) -> None:
            return None

        async def remove(self, container_id: str) -> None:
            return None

        async def inspect(self, container_id: str) -> RuntimeStatus:
            return RuntimeStatus(running=False)

        async def wait_exit(self, container_id: str) -> int | None:
            return None

        async def stats(self, container_id: str) -> dict[str, Any]:
            return {}

        async def logs(self, container_id: str, *, tail: int = 200) -> str:
            return ""

        async def close(self) -> None:
            return None

    async def _noop_state(state: DriverInstanceState, reason: str | None) -> None:
        return None

    async def _noop_health(metrics: dict[str, Any]) -> None:
        return None

    backend = _FailingBackend()
    supervisor = SandboxSupervisor(
        SandboxSpec(
            instance_id=f"verify-restart-{uuid4().hex[:8]}",
            driver_id="verify-restart-driver",
            version="1.0.0",
            image="registry.local/iov/verify:1.0.0",
            image_digest="",
            entrypoint="echo_driver.py",
            ipc_version="1.0",
            ipc_socket=f"/tmp/verify-restart-{uuid4().hex[:8]}.sock",
            limits=SandboxLimits(),
        ),
        backend,  # type: ignore[arg-type]
        circuit=DriverCircuit(threshold=10, open_seconds=60.0, recovery_seconds=0.0),
        config=SupervisorConfig(
            health_timeout_s=0.2,
            start_timeout_s=0.2,
            backoff_min_s=0.0,
            backoff_max_s=0.0,
            backoff_jitter_s=0.0,
            exit_poll_s=0.05,
        ),
        on_state=_noop_state,
        on_health=_noop_health,
    )
    try:
        await supervisor.start_initial()
    except Exception:  # noqa: BLE001 - 预期首次启动失败
        pass
    check(supervisor.restart_count == 0, "首次启动失败不计入 restart_count")
    stopper = asyncio.create_task(_stop_after(supervisor, 0.05))
    try:
        await supervisor._restart_loop()  # noqa: SLF001 - 校验重启计数口径
    finally:
        await stopper
    check(
        backend.attempts >= 1 and supervisor.restart_count >= 1,
        f"启动失败计入 restart_count -> attempts={backend.attempts} restarts={supervisor.restart_count}",
    )
    await supervisor.stop()


async def _stop_after(supervisor: Any, delay_s: float) -> None:
    await asyncio.sleep(delay_s)
    supervisor._stop_event.set()  # noqa: SLF001 - 停止测试监督循环


async def _verify_startup_reconcile(settings: Settings, tenant_id: str, suffix: str) -> None:
    """后端重启接管：遗留 RUNNING/container_id 实例按持久化 init_config 重新拉起。"""
    from iov_sdk.infra.repo import DriverRepository
    from iov_sdk.modules.driver.runtime import DriverRuntimeService

    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=60.0) as client:
        manifest = _sign_driver_manifest(_driver_manifest(f"verify-rt-reconcile-{suffix}"), settings.driver_signing_key)
        created = await client.post("/v1/drivers", headers=headers, json=manifest)
        driver_id = (created.json() if created.status_code == 201 else {}).get("driverId")
    check(bool(driver_id), f"driver 接管用例注册驱动 -> {created.status_code}")
    if not driver_id:
        return

    db = Postgres(settings)
    await db.connect()
    repo = DriverRepository(db)
    audit = AuditRepository(db, settings.audit_hmac_key)
    instance_id = uuid4()
    service = DriverRuntimeService(repo, audit, settings)
    try:
        await repo.create_instance(
            UUID(str(driver_id)),
            "1.0.0",
            settings.cell_id,
            "RUNNING",
            instance_id=instance_id,
            ipc_socket=f"/tmp/verify-reconcile-{uuid4().hex[:8]}.sock",
            last_health={"state": "RUNNING", "circuitState": "CLOSED"},
            init_config={
                "tenantId": tenant_id,
                "config": {"version": "7", "collectionInterval": 0},
            },
        )
        await repo.update_instance(instance_id, container_id="stale-container-id")
        await service.startup()
        row = await repo.get_instance(instance_id) or {}
        history = await repo.list_health(instance_id, limit=10)
        container_id = str(row.get("container_id") or "")
        last_health = row.get("last_health") or {}
        check(
            row.get("state") == "RUNNING"
            and bool(container_id)
            and container_id != "stale-container-id"
            and str(last_health.get("state")) == "RUNNING"
            and any(item["state"] == "STARTING" for item in history),
            f"后端重启接管遗留实例并复位旧 container/last_health -> state={row.get('state')} container={container_id}",
        )
        health = await service.invoke(instance_id, "health", {})
        check(
            (health or {}).get("configVersion") == "7",
            f"接管后按持久化 init_config 重新注入 -> {(health or {}).get('configVersion')}",
        )
    finally:
        await service.shutdown()
        await db.close()


async def _verify_sandbox_runtime_units() -> None:
    """沙箱纯逻辑校验：digest 选择、不可变引用、pull 语义与 CIDR+端口白名单。"""
    from iov_sdk.kernel.errors import AppError
    from iov_sdk.modules.sandbox.backend import (
        DockerBackend,
        ProcessBackend,
        SandboxLimits,
        SandboxSpec,
        immutable_image_reference,
    )
    from iov_sdk.modules.sandbox.oci import (
        INDEX_MEDIA_TYPES,
        MANIFEST_MEDIA_TYPES,
        OciReference,
        OciRegistryClient,
        sha256_digest,
    )
    from iov_sdk.modules.sandbox.policy import (
        firewall_commands,
        parse_egress_rules,
    )

    digest = "sha256:" + "a" * 64
    check(
        immutable_image_reference("oci://registry.local/iov/demo:1.0.0", digest) == f"registry.local/iov/demo@{digest}",
        "Docker 创建容器使用不可变 digest 引用",
    )

    rules = parse_egress_rules(["10.20.0.0/24:502", "fd00::/48:502"])
    check(
        len(rules) == 2 and rules[0].render() == "10.20.0.0/24:502" and rules[1].render() == "fd00::/48:502",
        "CIDR+端口白名单解析 -> 10.20.0.0/24:502 / fd00::/48:502",
    )
    rejected = []
    for entry in ("10.0.0.0/8:502", "172.16.0.0/12:502", "0.0.0.0/0:443", "::/0:443"):
        try:
            parse_egress_rules([entry])
        except AppError as exc:
            rejected.append(exc.code == "DRV_UNSUPPORTED")
        else:
            rejected.append(False)
    check(all(rejected), f"过宽/全网白名单被拒绝 -> {rejected}")
    commands = firewall_commands("172.20.0.5", rules, comment="iov-verify")
    check(
        any("--dport" in command and "502" in command for command in commands)
        and any(command[-1] == "DROP" for command in commands),
        "egress 防火墙规则生成 -> 默认拒绝 + CIDR/端口放行",
    )

    child_raw = {
        "mediaType": MANIFEST_MEDIA_TYPES[0],
        "config": {"digest": "sha256:" + "b" * 64, "size": 2},
        "layers": [],
    }
    child_bytes = json.dumps(child_raw).encode("utf-8")
    child_digest = sha256_digest(child_bytes)
    index_raw = {
        "mediaType": INDEX_MEDIA_TYPES[0],
        "manifests": [
            {
                "mediaType": MANIFEST_MEDIA_TYPES[0],
                "digest": child_digest,
                "size": len(child_bytes),
                "platform": {"os": "linux", "architecture": "amd64"},
            }
        ],
    }
    index_bytes = json.dumps(index_raw).encode("utf-8")
    index_digest = sha256_digest(index_bytes)

    def registry(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith(f"/manifests/{index_digest}"):
            return httpx.Response(
                200,
                content=index_bytes,
                headers={
                    "content-type": INDEX_MEDIA_TYPES[0],
                    "docker-content-digest": index_digest,
                },
            )
        if request.url.path.endswith(f"/manifests/{child_digest}"):
            return httpx.Response(
                200,
                content=child_bytes,
                headers={
                    "content-type": MANIFEST_MEDIA_TYPES[0],
                    "docker-content-digest": child_digest,
                },
            )
        return httpx.Response(404, json={"errors": [{"code": "MANIFEST_UNKNOWN"}]})

    oci = OciRegistryClient(client=httpx.AsyncClient(transport=httpx.MockTransport(registry)))
    try:
        resolved = await oci.resolve(OciReference("registry.local", "iov/verify", digest=index_digest))
    finally:
        await oci.close()
    check(
        resolved.digest == child_digest,
        f"index 固定 digest 时按子 manifest digest 校验 -> {resolved.digest}",
    )

    process = ProcessBackend()
    try:
        await process.pull(OciReference("registry.local", "iov/verify", tag="1.0.0"), None)
    except AppError as exc:
        check(
            exc.code == "DRV_UNSUPPORTED",
            f"process 后端拉取镜像显式不支持 -> {exc.code}",
        )
    else:
        check(False, "process 后端拉取镜像应显式报不支持")

    captured: dict[str, Any] = {}

    def docker_api(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/containers/create":
            captured["body"] = json.loads(request.content)
            return httpx.Response(201, json={"Id": "verify-container"})
        return httpx.Response(404, json={"message": "not found"})

    docker = DockerBackend("/nonexistent/docker.sock")
    docker._client = httpx.AsyncClient(  # noqa: SLF001 - 校验 Docker API 请求体
        transport=httpx.MockTransport(docker_api), base_url="http://docker"
    )
    try:
        await docker.create(
            SandboxSpec(
                instance_id="verify-instance",
                driver_id="verify-driver",
                version="1.0.0",
                image="registry.local/iov/verify:1.0.0",
                image_digest=digest,
                entrypoint="echo_driver.py",
                ipc_version="1.0",
                ipc_socket="/tmp/iov-verify-driver.sock",
                limits=SandboxLimits(),
            )
        )
    finally:
        await docker.close()
    check(
        (captured.get("body") or {}).get("Image") == f"registry.local/iov/verify@{digest}",
        f"Docker 容器 Image 使用 digest -> {(captured.get('body') or {}).get('Image')}",
    )


async def verify_raw_consumption(settings: Settings, tenant_id: str) -> None:
    """原始报文消费：运行时开关、租户策略、对象存储落盘、raw_ingested 与就绪指标。"""
    from aiokafka import AIOKafkaProducer

    from iov_sdk.infra.objectstore import ObjectStore

    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    pilot_tenant = str(uuid5(NAMESPACE_URL, "iov-seed:tenant:pilot"))

    def ch_query(sql: str) -> list[dict[str, Any]]:
        response = httpx.post(
            settings.clickhouse_url,
            params={"query": sql, "default_format": "JSON"},
            timeout=20.0,
        )
        return response.json().get("data", []) if response.status_code == 200 else []

    async def poll_event(event_id: UUID, *, kind: str, expect: bool) -> dict[str, Any] | None:
        sql = (
            "SELECT event_id, event_type, raw_ref, payload FROM iov.event FINAL "
            f"WHERE event_id = '{event_id}' AND event_type = '{kind}' LIMIT 1"
        )
        deadline = time.time() + 25
        while time.time() < deadline:
            rows = await asyncio.to_thread(ch_query, sql)
            if rows and expect:
                return rows[0]
            if not rows and not expect:
                return None
            await asyncio.sleep(1)
        return rows[0] if rows else None

    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        # 基线：先停一次，确保幂等且状态可查询
        stopped = await client.post("/v1/ingest/consumer/stop", headers=headers)
        stopped_body = stopped.json() if stopped.status_code == 200 else {}
        check(
            stopped.status_code == 200 and stopped_body.get("status", {}).get("running") is False,
            f"raw consumer stop idempotent -> {stopped.status_code} {stopped_body.get('changed')}",
        )
        status = await client.get("/v1/ingest/consumer", headers=headers)
        status_body = status.json() if status.status_code == 200 else {}
        check(
            status.status_code == 200
            and status_body.get("running") is False
            and "lag" in status_body
            and "errorRate" in status_body
            and "processingRate" in status_body,
            f"raw consumer status(stopped) -> {status.status_code} {status_body}",
        )
        unauthorized = await client.get("/v1/ingest/consumer")
        check(
            unauthorized.status_code == 401,
            f"raw consumer status requires auth -> {unauthorized.status_code}",
        )

        started = await client.post("/v1/ingest/consumer/start", headers=headers)
        started_body = started.json() if started.status_code == 200 else {}
        check(
            started.status_code == 200
            and started_body.get("changed") is True
            and started_body.get("status", {}).get("running") is True,
            f"raw consumer start -> {started.status_code} {started_body.get('changed')}",
        )
        again = await client.post("/v1/ingest/consumer/start", headers=headers)
        again_body = again.json() if again.status_code == 200 else {}
        check(
            again.status_code == 200 and again_body.get("changed") is False,
            f"raw consumer start idempotent -> {again.status_code} {again_body.get('changed')}",
        )

        for _ in range(60):
            probe = await client.get("/v1/ingest/consumer", headers=headers)
            if probe.status_code == 200 and probe.json().get("ready"):
                break
            await asyncio.sleep(0.5)
        ready_body = probe.json() if probe.status_code == 200 else {}
        check(bool(ready_body.get("ready")), f"raw consumer ready -> {ready_body.get('ready')}")

        readyz = await client.get("/readyz")
        readyz_body = readyz.json() if readyz.status_code == 200 else {}
        consumer_health = readyz_body.get("rawConsumer") or {}
        check(
            readyz.status_code == 200
            and consumer_health.get("enabled") is True
            and consumer_health.get("running") is True,
            f"readyz reflects raw consumer -> {consumer_health}",
        )
        metrics = await client.get("/metrics", timeout=20.0)
        check(
            metrics.status_code == 200
            and "raw_consumer_running" in metrics.text
            and "raw_consumer_lag" in metrics.text
            and "raw_consumer_failed_total" in metrics.text,
            f"prometheus raw consumer metrics -> {metrics.status_code}",
        )

        # 租户策略：写入、幂等读取、非法模式与跨租户隔离
        put = await client.put(
            f"/v1/ingest/tenants/{pilot_tenant}/policy",
            headers=headers,
            json={"mode": "retain"},
        )
        put_body = put.json() if put.status_code == 200 else {}
        check(
            put.status_code == 200 and put_body.get("mode") == "retain",
            f"tenant consumption policy put -> {put.status_code} {put_body.get('mode')}",
        )
        repeat = await client.put(
            f"/v1/ingest/tenants/{pilot_tenant}/policy",
            headers=headers,
            json={"mode": "retain"},
        )
        check(repeat.status_code == 200, f"tenant consumption policy idempotent -> {repeat.status_code}")
        fetched = await client.get(f"/v1/ingest/tenants/{pilot_tenant}/policy", headers=headers)
        fetched_body = fetched.json() if fetched.status_code == 200 else {}
        check(
            fetched.status_code == 200 and fetched_body.get("mode") == "retain",
            f"tenant consumption policy get -> {fetched.status_code} {fetched_body.get('mode')}",
        )
        invalid = await client.put(
            f"/v1/ingest/tenants/{pilot_tenant}/policy",
            headers=headers,
            json={"mode": "invalid"},
        )
        check(invalid.status_code == 422, f"tenant consumption policy invalid mode -> {invalid.status_code}")
        pilot_token = make_token(settings, pilot_tenant, roles=["tenant_admin"])
        cross = await client.put(
            f"/v1/ingest/tenants/{tenant_id}/policy",
            headers={"Authorization": f"Bearer {pilot_token}"},
            json={"mode": "skip"},
        )
        check(
            cross.status_code == 403 and cross.json().get("code") == "TENANT_MISMATCH",
            f"tenant consumption policy isolation -> {cross.status_code} {cross.json().get('code')}",
        )

        devices = await client.get("/v1/devices", headers=headers, params={"limit": 100})
        device = next(
            (
                item
                for item in (devices.json().get("items", []) if devices.status_code == 200 else [])
                if item.get("deviceKey") == "dev-th-0001"
            ),
            None,
        )
        if not check(bool(device), f"raw consumption seed device -> {devices.status_code}"):
            return
        device_id = str(device["deviceId"])
        auth_headers = {
            "X-Device-Key": str(device["deviceKey"]),
            "X-Device-Secret": f"secret:{device['deviceKey']}",
            "X-Tenant-Id": tenant_id,
        }

        # 完整消费：真实写入对象存储、生成 rawRef 与 raw_ingested
        consume_event_id = uuid4()
        message = {
            "eventId": str(consume_event_id),
            "eventType": "telemetry",
            "eventKey": "sensor.mapping",
            "level": "info",
            "deviceTs": datetime.now(UTC).isoformat(),
            "rawCode": "verify-raw",
            # sensor.mapping 含 $mode 规则，缺省会按 MAP_RULE_MISSING 进 DLQ。
            "payload": {"temperature": 36.6, "humidity": 55, "mode": "0"},
        }
        accepted = await client.post("/v1/ingest/http/messages", headers=auth_headers, json={"messages": [message]})
        check(accepted.status_code == 202, f"raw consumption ingest -> {accepted.status_code}")
        event_row = await poll_event(consume_event_id, kind="telemetry", expect=True)
        raw_ref = str((event_row or {}).get("raw_ref") or "")
        check(
            event_row is not None and raw_ref.startswith(f"s3://{settings.s3_bucket_raw}/raw/"),
            f"raw consumption standard event rawRef -> {raw_ref}",
        )
        ingested = (
            await asyncio.to_thread(
                ch_query,
                "SELECT event_id, raw_ref FROM iov.event FINAL WHERE event_type = 'raw_ingested' "
                f"AND JSONExtractString(payload, 'sourceEventId') = '{consume_event_id}' LIMIT 1",
            )
            or []
        )
        check(
            bool(ingested) and ingested[0].get("raw_ref") == raw_ref,
            f"raw_ingested event -> {ingested[:1]}",
        )
        if raw_ref.startswith("s3://"):
            bucket, key = raw_ref[len("s3://") :].split("/", 1)
            store = ObjectStore(settings)
            data = await store.get_bytes(bucket, key)
            stored = json.loads(data)
            check(
                stored.get("eventId") == str(consume_event_id),
                f"raw object uploaded -> {bucket}/{key} ({len(data)} bytes)",
            )
        else:
            check(False, "raw object uploaded -> rawRef 非 s3 路径")

        # 归一化幂等：同一原始报文重复投递不重复写对象，raw_ingested 也不重复
        producer = AIOKafkaProducer(bootstrap_servers=settings.kafka_brokers.split(","))
        await producer.start()
        duplicate_event_id = uuid4()
        envelope = {
            "eventId": str(duplicate_event_id),
            "tenantId": tenant_id,
            "deviceId": device_id,
            "eventType": "telemetry",
            "eventKey": "sensor.mapping",
            "level": "info",
            "deviceTs": datetime.now(UTC).isoformat(),
            "rawCode": "verify-raw",
            "payload": {"temperature": 36.6, "humidity": 55, "mode": "0"},
        }
        try:
            for _ in range(2):
                await producer.send_and_wait(
                    "iov.raw", json.dumps(envelope).encode("utf-8"), key=device_id.encode("utf-8")
                )
                await asyncio.sleep(0.5)
        finally:
            await producer.stop()
        duplicate_row = await poll_event(duplicate_event_id, kind="telemetry", expect=True)
        check(duplicate_row is not None, "raw consumption duplicate event -> produced")
        await asyncio.sleep(2)
        counts = await asyncio.to_thread(
            ch_query,
            "SELECT count() AS c FROM iov.event FINAL WHERE event_id = "
            f"'{duplicate_event_id}' AND event_type = 'telemetry'",
        )
        count = int(counts[0]["c"]) if counts else 0
        check(count == 1, f"raw consumption event idempotent -> {count} row(s)")
        duplicate_ingested = await asyncio.to_thread(
            ch_query,
            "SELECT count() AS c FROM iov.event FINAL WHERE event_type = 'raw_ingested' "
            f"AND JSONExtractString(payload, 'sourceEventId') = '{duplicate_event_id}'",
        )
        ingested_count = int(duplicate_ingested[0]["c"]) if duplicate_ingested else 0
        check(
            ingested_count == 1,
            f"raw_ingested idempotent -> {ingested_count} row(s)",
        )

        # 留存：只落对象存储与 raw_ingested，不产生标准遥测事件
        retained = await client.put(f"/v1/ingest/tenants/{tenant_id}/policy", headers=headers, json={"mode": "retain"})
        check(retained.status_code == 200, f"tenant policy retain -> {retained.status_code}")
        retain_event_id = uuid4()
        retained_accepted = await client.post(
            "/v1/ingest/http/messages",
            headers=auth_headers,
            json={
                "messages": [
                    {
                        **message,
                        "eventId": str(retain_event_id),
                        "payload": {"temperature": 35.5, "humidity": 50},
                    }
                ]
            },
        )
        check(
            retained_accepted.status_code == 202,
            f"tenant retain ingest -> {retained_accepted.status_code}",
        )
        # 消费位点可能落后于积压（启动时先追上历史报文），这里轮询等待而不是立即断言。
        retain_ingested: list[dict[str, Any]] = []
        retain_deadline = time.time() + 25
        while time.time() < retain_deadline:
            retain_ingested = await asyncio.to_thread(
                ch_query,
                "SELECT count() AS c FROM iov.event FINAL WHERE event_type = 'raw_ingested' "
                f"AND JSONExtractString(payload, 'sourceEventId') = '{retain_event_id}'",
            )
            if retain_ingested and int(retain_ingested[0]["c"]) == 1:
                break
            await asyncio.sleep(1)
        check(
            bool(retain_ingested) and int(retain_ingested[0]["c"]) == 1,
            f"tenant retain raw_ingested -> {retain_ingested[:1]}",
        )
        await asyncio.sleep(1)
        retain_telemetry = await asyncio.to_thread(
            ch_query,
            "SELECT count() AS c FROM iov.event FINAL WHERE event_id = "
            f"'{retain_event_id}' AND event_type = 'telemetry'",
        )
        check(
            bool(retain_telemetry) and int(retain_telemetry[0]["c"]) == 0,
            f"tenant retain skips downstream -> {retain_telemetry[:1]}",
        )

        # 跳过：既不落对象存储，也不产生 raw_ingested 与标准事件
        skipped = await client.put(f"/v1/ingest/tenants/{tenant_id}/policy", headers=headers, json={"mode": "skip"})
        check(skipped.status_code == 200, f"tenant policy skip -> {skipped.status_code}")
        skip_event_id = uuid4()
        skipped_accepted = await client.post(
            "/v1/ingest/http/messages",
            headers=auth_headers,
            json={
                "messages": [
                    {
                        **message,
                        "eventId": str(skip_event_id),
                        "payload": {"temperature": 34.5, "humidity": 45},
                    }
                ]
            },
        )
        check(
            skipped_accepted.status_code == 202,
            f"tenant skip ingest -> {skipped_accepted.status_code}",
        )
        await asyncio.sleep(2)
        skip_counts = await asyncio.to_thread(
            ch_query,
            f"SELECT count() AS c FROM iov.event FINAL WHERE event_id = '{skip_event_id}'",
        )
        skip_ingested = await asyncio.to_thread(
            ch_query,
            "SELECT count() AS c FROM iov.event FINAL WHERE event_type = 'raw_ingested' "
            f"AND JSONExtractString(payload, 'sourceEventId') = '{skip_event_id}'",
        )
        check(
            bool(skip_counts)
            and int(skip_counts[0]["c"]) == 0
            and bool(skip_ingested)
            and int(skip_ingested[0]["c"]) == 0,
            f"tenant skip -> events={skip_counts[:1]} ingested={skip_ingested[:1]}",
        )

        restored = await client.put(f"/v1/ingest/tenants/{tenant_id}/policy", headers=headers, json={"mode": "consume"})
        check(restored.status_code == 200, f"tenant policy restore -> {restored.status_code}")
        consumer_probe = await client.get("/v1/ingest/consumer", headers=headers)
        consumer_body = consumer_probe.json() if consumer_probe.status_code == 200 else {}
        check(
            int(consumer_body.get("processed", 0)) >= 1
            and int(consumer_body.get("rawStored", 0)) >= 1
            and int(consumer_body.get("rawIngested", 0)) >= 1,
            f"raw consumer counters -> processed={consumer_body.get('processed')}, "
            f"stored={consumer_body.get('rawStored')}, ingested={consumer_body.get('rawIngested')}",
        )

        stopped_again = await client.post("/v1/ingest/consumer/stop", headers=headers)
        stopped_again_body = stopped_again.json() if stopped_again.status_code == 200 else {}
        check(
            stopped_again.status_code == 200 and stopped_again_body.get("status", {}).get("running") is False,
            f"raw consumer stopped -> {stopped_again.status_code}",
        )
        repeat_stop = await client.post("/v1/ingest/consumer/stop", headers=headers)
        repeat_stop_body = repeat_stop.json() if repeat_stop.status_code == 200 else {}
        check(
            repeat_stop.status_code == 200 and repeat_stop_body.get("changed") is False,
            f"raw consumer stop idempotent -> {repeat_stop_body.get('changed')}",
        )
        final_readyz = await client.get("/readyz")
        final_body = final_readyz.json() if final_readyz.status_code == 200 else {}
        check(
            final_readyz.status_code == 200
            and final_body.get("status") == "ready"
            and (final_body.get("rawConsumer") or {}).get("enabled") is False,
            f"readyz after raw consumer stop -> {final_body.get('rawConsumer')}",
        )


async def verify_driver_runtime(settings: Settings, tenant_id: str) -> None:
    """驱动运行时：OCI 引用/策略校验、沙箱启停、IPC、健康采集、崩溃重启与熔断。"""
    from iov_sdk.modules.sandbox.oci import parse_oci_reference, sha256_digest

    await _verify_sandbox_runtime_units()
    await _verify_restart_counting_and_circuit()
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    read_only = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    suffix = uuid4().hex[:8]
    check(
        parse_oci_reference("oci://registry.local/iov/demo@sha256:" + "0" * 64).digest == "sha256:" + "0" * 64,
        "OCI 引用解析 -> digest 保留",
    )
    check(
        sha256_digest(b"iov") == "sha256:" + __import__("hashlib").sha256(b"iov").hexdigest(),
        "OCI blob sha256 校验函数可用",
    )
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=30.0) as client:
        manifest = _sign_driver_manifest(_driver_manifest(f"verify-rt-{suffix}"), settings.driver_signing_key)
        created = await client.post("/v1/drivers", headers=headers, json=manifest)
        body = created.json() if created.status_code == 201 else {}
        check(
            created.status_code == 201 and bool(body.get("driverId")),
            f"driver runtime 注册夹具驱动 -> {created.status_code}",
        )
        driver_id = body.get("driverId")
        if not driver_id:
            return
        instance_id: str | None = None
        try:
            overloaded = _sign_driver_manifest(
                _driver_manifest(f"verify-rt-cpu-{suffix}", cpu="8"),
                settings.driver_signing_key,
            )
            rejected = await client.post("/v1/drivers", headers=headers, json=overloaded)
            check(
                rejected.status_code == 400 and rejected.json().get("code") == "DRV_UNSUPPORTED",
                f"driver CPU 配额超限被拒绝 -> {rejected.status_code}",
            )
            open_net = _sign_driver_manifest(
                _driver_manifest(f"verify-rt-net-{suffix}", network_allow=["0.0.0.0/0:443"]),
                settings.driver_signing_key,
            )
            rejected = await client.post("/v1/drivers", headers=headers, json=open_net)
            check(
                rejected.status_code == 400 and rejected.json().get("code") == "DRV_UNSUPPORTED",
                f"driver 全网白名单被拒绝 -> {rejected.status_code}",
            )
            wide_net = _sign_driver_manifest(
                _driver_manifest(f"verify-rt-net-wide-{suffix}", network_allow=["10.0.0.0/8:502"]),
                settings.driver_signing_key,
            )
            rejected = await client.post("/v1/drivers", headers=headers, json=wide_net)
            check(
                rejected.status_code == 400 and rejected.json().get("code") == "DRV_UNSUPPORTED",
                f"driver 过宽网段白名单被拒绝 -> {rejected.status_code}",
            )
            narrow_net = _sign_driver_manifest(
                _driver_manifest(
                    f"verify-rt-net-ok-{suffix}",
                    network_allow=["10.20.0.0/24:502"],
                ),
                settings.driver_signing_key,
            )
            accepted = await client.post("/v1/drivers", headers=headers, json=narrow_net)
            check(
                accepted.status_code == 201 and bool(accepted.json().get("driverId")),
                f"driver CIDR+端口白名单被接受 -> {accepted.status_code}",
            )
            denied = await client.post(
                f"/v1/drivers/{driver_id}/instances",
                headers=read_only,
                json={"version": "1.0.0"},
            )
            check(denied.status_code == 403, f"driver 实例启动需要 driver:operate -> {denied.status_code}")

            started = await client.post(
                f"/v1/drivers/{driver_id}/instances",
                headers=headers,
                json={
                    "version": "1.0.0",
                    "config": {"version": "1"},
                    "credential": "verify-short-lived",
                },
            )
            instance = started.json() if started.status_code == 201 else {}
            instance_id = instance.get("instanceId")
            check(
                started.status_code == 201 and instance.get("state") == "RUNNING",
                f"driver 沙箱实例启动 -> {started.status_code} state={instance.get('state')}",
            )
            if not instance_id:
                return
            check(bool(instance.get("ipcSocket")), f"driver 实例 IPC socket -> {instance.get('ipcSocket')}")

            instance_list = await client.get(
                "/v1/driver-instances", headers=headers, params={"driverId": driver_id}
            )
            instance_list_body = instance_list.json() if instance_list.status_code == 200 else {}
            listed_ids = {item.get("instanceId") for item in instance_list_body.get("items") or []}
            check(
                instance_list.status_code == 200 and instance_id in listed_ids,
                f"driver 实例全局列表 -> {instance_list.status_code}, count={len(listed_ids)}",
            )

            info = await client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                headers=headers,
                json={"method": "info", "params": {}},
            )
            info_body = info.json() if info.status_code == 200 else {}
            check(
                info.status_code == 200 and (info_body.get("result") or {}).get("protocol") == "mock",
                f"driver IPC info -> {info.status_code}",
            )
            collected = await client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                headers=headers,
                json={"method": "collect", "params": {"deviceId": "dev-th-0001"}},
            )
            points = (collected.json().get("result") or []) if collected.status_code == 200 else []
            check(len(points) == 2, f"driver IPC collect -> {len(points)} points")
            bad = await client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                headers=headers,
                json={"method": "unknown_method", "params": {}},
            )
            check(
                bad.status_code == 400 and bad.json().get("code") == "INVALID_ARGUMENT",
                f"driver IPC 非法方法被拒绝 -> {bad.status_code}",
            )

            health = await client.get(f"/v1/driver-instances/{instance_id}/health", headers=headers)
            health_body = health.json() if health.status_code == 200 else {}
            snapshot = health_body.get("lastHealth") or {}
            check(
                health.status_code == 200
                and health_body.get("circuitState") == "CLOSED"
                and "cpuPercent" in snapshot
                and "memoryMb" in snapshot,
                f"driver 健康采集 -> {health.status_code} lastHealth={sorted(snapshot)}",
            )
            metrics = await client.get("/metrics")
            check(
                "driver_instance_state" in metrics.text and "driver_health_cpu_percent" in metrics.text,
                "driver 指标暴露 -> driver_instance_state/driver_health_cpu_percent",
            )

            restarted = await client.post(f"/v1/driver-instances/{instance_id}/restart", headers=headers)
            check(
                restarted.status_code == 200 and restarted.json().get("state") in ("RESTARTING", "RUNNING"),
                f"driver 主动重启 -> {restarted.status_code}",
            )
            running = await _wait_driver_instance(client, headers, instance_id, states={"RUNNING"}, timeout_s=30)
            check(running.get("state") == "RUNNING", f"driver 重启后恢复 RUNNING -> {running.get('state')}")

            before = await client.get(f"/v1/driver-instances/{instance_id}", headers=headers)
            restarts = int((before.json() if before.status_code == 200 else {}).get("restartCount", 0))
            await client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                headers=headers,
                json={"method": "dispose", "params": {}},
            )
            recovered = await _wait_driver_instance(
                client,
                headers,
                instance_id,
                states={"RUNNING"},
                min_restarts=restarts + 1,
                timeout_s=30,
            )
            check(
                int(recovered.get("restartCount", 0)) > restarts,
                f"driver 异常退出自动拉起 -> restartCount={recovered.get('restartCount')}",
            )
            history = await client.get(f"/v1/driver-instances/{instance_id}/health", headers=headers)
            states = {
                item.get("state") for item in (history.json().get("history", []) if history.status_code == 200 else [])
            }
            check("CRASHED" in states, f"driver 崩溃事件入库 -> {sorted(states)}")

            # ---------------- 设备绑定：订阅事件、周期采集、配置推送 ----------------
            models = await client.get("/v1/device-models?limit=1", headers=headers)
            model_id = (
                str(((models.json().get("items") or [{}])[0]).get("modelId") or "") if models.status_code == 200 else ""
            )
            check(bool(model_id), f"driver 事件用例需要已有物模型 -> {models.status_code}")
            device_id = ""
            created_device = None
            # 设备按 Cell 分片：选出落在本 Cell 的设备，避免驱动实例按 cell_id 采集不到。
            for attempt in range(8):
                candidate = str(uuid4())
                created_device = await client.post(
                    "/v1/devices",
                    headers=headers,
                    json={
                        "deviceId": candidate,
                        "deviceKey": f"verify-driver-device-{suffix}-{attempt}",
                        "driverId": driver_id,
                        "modelId": model_id,
                    },
                )
                if created_device.status_code != 201:
                    break
                created_body = created_device.json()
                device_id = str(created_body.get("deviceId") or candidate)
                if str(created_body.get("cellId") or "") == str(settings.cell_id):
                    break
            activated = await client.post(f"/v1/devices/{device_id}/activate", headers=headers)
            check(
                bool(device_id)
                and created_device is not None
                and created_device.status_code == 201
                and activated.status_code == 200,
                f"driver 绑定设备注册并激活 -> "
                f"{created_device.status_code if created_device else '-'}/{activated.status_code}",
            )

            subscribed = await client.post(
                f"/v1/driver-instances/{instance_id}/subscriptions",
                headers=headers,
                json={"deviceId": device_id, "eventTypes": ["telemetry"]},
            )
            check(
                subscribed.status_code == 201,
                f"driver 订阅（JSON IPC 参数）-> {subscribed.status_code}",
            )
            pushed = await _wait_device_event(client, headers, device_id, event_key="driver.subscribed")
            check(
                pushed,
                "driver 订阅后主动事件按 device 分发落库 -> eventKey=driver.subscribed",
            )

            pushed_config = await client.post(
                f"/v1/driver-instances/{instance_id}/config",
                headers=headers,
                json={"config": {"version": "9", "collectionInterval": 0.5}},
            )
            config_body = pushed_config.json() if pushed_config.status_code == 200 else {}
            check(
                pushed_config.status_code == 200 and config_body.get("collectionIntervalS") == 0.5,
                "driver 配置变更经 on_config 推送 -> "
                f"{pushed_config.status_code} interval={config_body.get('collectionIntervalS')}",
            )
            scheduled = await _wait_device_event(client, headers, device_id, event_key="collect", timeout_s=20)
            check(scheduled, "driver 按 collection_interval 周期采集并落库 -> eventKey=collect")
            collection_metrics = await client.get("/metrics")
            check(
                "driver_collection_total" in collection_metrics.text,
                "driver 采集指标暴露 -> driver_collection_total",
            )

            # ---------------- 熔断经 lifecycle 投影与恢复回切 ----------------
            for _ in range(5):
                before_crash = await client.get(f"/v1/driver-instances/{instance_id}", headers=headers)
                crash_restarts = int(
                    (before_crash.json() if before_crash.status_code == 200 else {}).get("restartCount", 0)
                )
                await client.post(
                    f"/v1/driver-instances/{instance_id}/invoke",
                    headers=headers,
                    json={"method": "dispose", "params": {}},
                )
                deadline = time.monotonic() + 20
                opened_state = ""
                while time.monotonic() < deadline:
                    current = await client.get(f"/v1/driver-instances/{instance_id}", headers=headers)
                    payload = current.json() if current.status_code == 200 else {}
                    opened_state = str(payload.get("state") or "")
                    if opened_state == "OPEN":
                        break
                    # 拉起成功后立即制造下一次崩溃，保持连续失败计数不被健康检查清零。
                    if opened_state == "RUNNING" and int(payload.get("restartCount", 0)) > crash_restarts:
                        break
                    await asyncio.sleep(0.2)
                if opened_state == "OPEN":
                    break
            circuit_open = await _wait_driver_instance(client, headers, instance_id, states={"OPEN"}, timeout_s=30)
            degraded = await _wait_device_status(client, headers, device_id, status="DEGRADED")
            check(
                circuit_open.get("state") == "OPEN" and degraded == "DEGRADED",
                f"熔断经 lifecycle 投影设备 DEGRADED -> {circuit_open.get('state')}/{degraded}",
            )
            alarm_state = await _wait_device_alarm(
                client, headers, device_id, code="driver.circuit_open", state="ACTIVE"
            )
            check(alarm_state == "ACTIVE", f"熔断告警进入事件/告警通道 -> {alarm_state}")

            restarted_open = await client.post(f"/v1/driver-instances/{instance_id}/restart", headers=headers)
            recovered = await _wait_driver_instance(client, headers, instance_id, states={"RUNNING"}, timeout_s=40)
            active_again = await _wait_device_status(client, headers, device_id, status="ACTIVE")
            cleared = await _wait_device_alarm(client, headers, device_id, code="driver.circuit_open", state="CLEARED")
            check(
                restarted_open.status_code == 200
                and recovered.get("state") == "RUNNING"
                and active_again == "ACTIVE"
                and cleared == "CLEARED",
                f"熔断恢复后设备回切 ACTIVE 且告警 CLEARED -> {active_again}/{cleared}",
            )

            container_id = str(instance.get("containerId") or recovered.get("containerId") or "")
            check(bool(container_id), f"driver container_id 暴露 -> {container_id}")
            persist_db = Postgres(settings)
            await persist_db.connect()
            try:
                persisted_row = await persist_db.fetchrow(
                    "SELECT container_id, init_config FROM driver_instance WHERE instance_id=$1",
                    UUID(instance_id),
                )
                persisted = dict(persisted_row) if persisted_row else {}
            finally:
                await persist_db.close()
            persisted_config = (persisted.get("init_config") or {}).get("config") or {}
            check(
                str(persisted.get("container_id") or "") == container_id
                and str(persisted_config.get("version")) == "9",
                "driver container_id/init_config 持久化 -> "
                f"{persisted.get('container_id')} config={persisted_config.get('version')}",
            )

            duplicate = await client.post(
                f"/v1/drivers/{driver_id}/instances",
                headers=headers,
                json={"version": "1.0.0"},
            )
            check(
                duplicate.status_code == 500 and duplicate.json().get("code") == "DRV_LOAD_FAILED",
                f"driver 同版本重复启动被拒绝 -> {duplicate.status_code}",
            )

            stopped = await client.post(f"/v1/driver-instances/{instance_id}/stop", headers=headers)
            check(
                stopped.status_code == 200 and stopped.json().get("state") == "STOPPED",
                f"driver 实例停止 -> {stopped.status_code}",
            )
            offline = await client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                headers=headers,
                json={"method": "info", "params": {}},
            )
            check(
                offline.status_code == 500 and offline.json().get("code") == "DRV_LOAD_FAILED",
                f"driver 停止后拒绝调用 -> {offline.status_code}",
            )
        finally:
            if instance_id:
                await client.post(f"/v1/driver-instances/{instance_id}/stop", headers=headers)

    await _verify_startup_reconcile(settings, tenant_id, suffix)

    db = Postgres(settings)
    await db.connect()
    try:
        rows = await db.fetch(
            """
            SELECT column_name FROM information_schema.columns
            WHERE table_name IN ('driver_instance','driver_health')
            """
        )
        columns = {row["column_name"] for row in rows}
        required = {
            "container_id",
            "init_config",
            "image_digest",
            "ipc_socket",
            "restart_count",
            "last_error",
            "stopped_at",
        }
        check(required.issubset(columns), f"driver 运行时迁移列 -> {sorted(required & columns)}")
    finally:
        await db.close()


async def verify_northbound_mqtt(settings: Settings, tenant_id: str) -> None:
    """真实 MQTT 投递、连接复用、过滤维度与失败重试/DLQ。"""
    import threading

    import paho.mqtt.client as mqtt

    from iov_sdk.infra import ClickHouseClient, Postgres
    from iov_sdk.infra.repo import (
        AuditRepository,
        DeviceRegistryRepository,
        SubscriptionRepository,
    )
    from iov_sdk.modules.stream import EventService, NorthboundMqttPublisher

    check(
        isinstance(settings.northbound_mqtt_max_attempts, int) and settings.northbound_mqtt_max_attempts >= 1,
        f"northbound mqtt max_attempts -> {settings.northbound_mqtt_max_attempts}",
    )
    check(
        0 <= settings.northbound_mqtt_qos <= 2,
        f"northbound mqtt qos -> {settings.northbound_mqtt_qos}",
    )
    check(
        settings.northbound_mqtt_reconnect_min_delay_s <= settings.northbound_mqtt_reconnect_max_delay_s,
        "northbound mqtt reconnect delay range -> ok",
    )

    broker_host = settings.northbound_mqtt_host or settings.mqtt_host
    if not broker_host:
        check(True, "northbound mqtt -> broker 未配置，跳过真实投递校验")
        return
    broker_port = settings.northbound_mqtt_port if settings.northbound_mqtt_host else settings.mqtt_port
    username = settings.northbound_mqtt_username or settings.mqtt_bridge_username
    password = settings.northbound_mqtt_password or settings.mqtt_bridge_password

    received: list[tuple[str, bytes]] = []
    received_lock = threading.Lock()
    connected = threading.Event()
    topic_root = f"iov/verify/northbound/{uuid4().hex[:8]}"

    subscriber = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"verify-nb-{uuid4().hex[:8]}",
        protocol=mqtt.MQTTv311,
    )
    if username:
        subscriber.username_pw_set(username, password or None)

    def on_connect(client: Any, userdata: Any, flags: Any, reason_code: Any, properties: Any = None) -> None:
        if not getattr(reason_code, "is_failure", True):
            client.subscribe(f"{topic_root}/#", qos=1)
            connected.set()

    def on_message(client: Any, userdata: Any, message: Any) -> None:
        with received_lock:
            received.append((str(message.topic), bytes(message.payload)))

    subscriber.on_connect = on_connect
    subscriber.on_message = on_message

    async def wait_topics(expected: set[str], timeout_s: float = 5.0) -> set[str]:
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            with received_lock:
                seen = {topic for topic, _ in received}
            if expected.issubset(seen):
                return seen
            await asyncio.sleep(0.1)
        with received_lock:
            return {topic for topic, _ in received}

    try:
        subscriber.connect_async(broker_host, broker_port, keepalive=15)
        subscriber.loop_start()
        check(
            connected.wait(10),
            f"northbound mqtt subscriber -> {broker_host}:{broker_port}",
        )

        publisher = NorthboundMqttPublisher(settings)
        try:
            reuse_topics = {f"{topic_root}/reuse-a", f"{topic_root}/reuse-b"}
            for topic in sorted(reuse_topics):
                await publisher.publish(
                    {"type": "mqtt", "topic": topic, "qos": 1},
                    {"subscriptionId": "verify-northbound", "event": {"event_id": topic}},
                )
            seen = await wait_topics(reuse_topics)
            check(
                reuse_topics.issubset(seen),
                f"northbound mqtt delivery -> {sorted(reuse_topics & seen)}",
            )
            check(
                publisher.active_connections == 1,
                f"northbound mqtt connection reuse -> {publisher.active_connections}",
            )

            tenant = UUID(tenant_id)
            device_id = uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001")
            site_a = uuid5(NAMESPACE_URL, "iov-seed:site:hospital-a")
            site_b = uuid5(NAMESPACE_URL, "iov-seed:site:hospital-b")
            db = Postgres(settings)
            await db.connect()
            ch = ClickHouseClient(settings)
            subs = SubscriptionRepository(db)
            registry = DeviceRegistryRepository(db)
            audit = AuditRepository(db, settings.audit_hmac_key)
            created: list[UUID] = []
            try:
                device = await registry.get_device(tenant, device_id)
                check(device is not None, "northbound filter -> seed device exists")
                if device is None:
                    return
                model = await registry.get_device_model(tenant, device["model_id"])
                check(
                    (model or {}).get("device_type") == "sensor",
                    f"northbound filter -> device_type={(model or {}).get('device_type')}",
                )

                cases: list[tuple[str, dict[str, Any], bool]] = [
                    ("device-type-hit", {"deviceTypes": ["sensor"], "levels": ["info"]}, True),
                    ("device-type-miss", {"deviceTypes": ["camera"], "levels": ["info"]}, False),
                    ("site-hit", {"siteIds": [str(site_a)], "levels": ["info"]}, True),
                    ("site-miss", {"siteIds": [str(site_b)], "levels": ["info"]}, False),
                    ("device-hit", {"deviceIds": [str(device_id)], "levels": ["info"]}, True),
                    ("device-miss", {"deviceIds": [str(uuid4())], "levels": ["info"]}, False),
                ]
                for name, filter_, _ in cases:
                    row = await subs.create(
                        tenant,
                        filter_,
                        {"type": "mqtt", "topic": f"{topic_root}/{name}", "qos": 1},
                    )
                    created.append(row["subscription_id"])

                envelope = {
                    "event_id": uuid4(),
                    "tenant_id": tenant,
                    "device_id": device_id,
                    "device_key": device["device_key"],
                    "event_type": "telemetry",
                    "event_key": "verify.northbound",
                    "level": "info",
                    "device_ts": datetime.now(UTC),
                    "server_ts": datetime.now(UTC),
                    "model_id": device["model_id"],
                    "model_version": "1.0.0",
                    "mapping_version": "1.0.0",
                    "schema_version": "1.0.0",
                    "raw_code": "",
                    "payload": {"verify": True},
                    "raw_ref": "",
                    "replay_of": None,
                    "is_current": 1,
                    "ingest_version": int(time.time() * 1000),
                }
                events = EventService(
                    ch,
                    subs,
                    audit,
                    registry,
                    publisher,
                    mqtt_max_attempts=2,
                    mqtt_retry_backoff_s=0.05,
                )
                with received_lock:
                    received.clear()
                await events.dispatch(envelope)
                expected = {f"{topic_root}/{name}" for name, _, hit in cases if hit}
                seen = await wait_topics(expected)
                check(
                    expected.issubset(seen),
                    f"northbound filter hits -> {sorted(expected & seen)}",
                )
                misses = {f"{topic_root}/{name}" for name, _, hit in cases if not hit}
                check(
                    not (misses & seen),
                    f"northbound filter misses -> {sorted(misses & seen)}",
                )

                bad_settings = settings.model_copy(
                    update={
                        "northbound_mqtt_connect_timeout_s": 0.3,
                        "northbound_mqtt_publish_timeout_s": 0.3,
                    }
                )
                bad_publisher = NorthboundMqttPublisher(bad_settings)
                bad_row = await subs.create(
                    tenant,
                    {"levels": ["info"]},
                    {
                        "type": "mqtt",
                        "topic": f"{topic_root}/bad",
                        "qos": 1,
                        "broker": {"host": "127.0.0.1", "port": 9},
                    },
                )
                created.append(bad_row["subscription_id"])
                try:
                    bad_events = EventService(
                        ch,
                        subs,
                        audit,
                        registry,
                        bad_publisher,
                        mqtt_max_attempts=2,
                        mqtt_retry_backoff_s=0.05,
                    )
                    bad_envelope = {**envelope, "event_id": uuid4()}
                    await bad_events.dispatch(bad_envelope)
                    rows = await ch.query(
                        "SELECT reason, retry_count FROM event_dlq WHERE "
                        f"raw_ref = '{bad_envelope['event_id']}' "
                        "AND reason = 'subscription_delivery_failed'"
                    )
                    check(bool(rows), "northbound mqtt failure -> event_dlq written")
                    check(
                        bool(rows) and int(rows[0].get("retry_count") or 0) == 1,
                        f"northbound mqtt retry_count -> {rows[0].get('retry_count') if rows else None}",
                    )
                finally:
                    await bad_publisher.close()
            finally:
                for subscription_id in created:
                    await subs.delete(tenant, subscription_id)
                await ch.close()
                await db.close()
        finally:
            await publisher.close()
    finally:
        try:
            subscriber.disconnect()
        finally:
            subscriber.loop_stop()


async def verify_northbound_webhook_dlq(settings: Settings, tenant_id: str) -> None:
    """Webhook 失败重试、DLQ 字段完整性、查询接口与幂等重放。"""
    import socket
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

    from iov_sdk.infra import ClickHouseClient
    from iov_sdk.infra.repo import (
        DeviceRegistryRepository,
        EventDlqReplayRepository,
        SubscriptionRepository,
    )
    from iov_sdk.modules.stream import EventService, NorthboundMqttPublisher

    check(
        isinstance(settings.northbound_webhook_max_attempts, int) and settings.northbound_webhook_max_attempts >= 1,
        f"northbound webhook max_attempts -> {settings.northbound_webhook_max_attempts}",
    )
    check(
        settings.northbound_webhook_retry_backoff_s >= 0,
        f"northbound webhook retry_backoff -> {settings.northbound_webhook_retry_backoff_s}",
    )
    check(
        settings.northbound_webhook_timeout_s > 0,
        f"northbound webhook timeout -> {settings.northbound_webhook_timeout_s}",
    )
    check(
        settings.northbound_dlq_replay_batch_limit >= 1,
        f"northbound dlq replay batch limit -> {settings.northbound_dlq_replay_batch_limit}",
    )

    probe = ClickHouseClient(settings)
    try:
        columns = {row["name"] for row in await probe.query("DESCRIBE TABLE iov.event_dlq")}
        required = {
            "subscription_id",
            "event_id",
            "target_type",
            "max_retry",
            "status",
            "replay_count",
            "replayed_at",
        }
        check(required.issubset(columns), f"event_dlq 新增列 -> {sorted(required & columns)}")
    finally:
        await probe.close()

    state: dict[str, Any] = {"status": 500}
    received: list[bytes] = []
    lock = threading.Lock()

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:  # noqa: N802 - BaseHTTPRequestHandler 约定
            length = int(self.headers.get("Content-Length") or 0)
            body = self.rfile.read(length)
            with lock:
                received.append(body)
                status = int(state["status"])
            self.send_response(status)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *args: Any) -> None:
            return None

    server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    hook_url = f"http://{socket.gethostname()}:{server.server_port}/hook"

    tenant = UUID(tenant_id)
    device_id = uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001")
    db = Postgres(settings)
    ch = ClickHouseClient(settings)
    await db.connect()
    subs = SubscriptionRepository(db)
    registry = DeviceRegistryRepository(db)
    audit = AuditRepository(db, settings.audit_hmac_key)
    dlq_replays = EventDlqReplayRepository(db)
    publisher = NorthboundMqttPublisher(settings)
    created: list[UUID] = []
    try:
        device = await registry.get_device(tenant, device_id)
        check(device is not None, "webhook dlq -> seed device exists")
        if device is None:
            return
        subscription = await subs.create(
            tenant,
            {"levels": ["info"]},
            {"type": "webhook", "url": hook_url, "secret": "verify-dlq-secret"},
        )
        created.append(subscription["subscription_id"])
        event_id = uuid4()
        envelope = {
            "event_id": event_id,
            "tenant_id": tenant,
            "device_id": device_id,
            "device_key": device["device_key"],
            "event_type": "telemetry",
            "event_key": "verify.webhook.dlq",
            "level": "info",
            "device_ts": datetime.now(UTC),
            "server_ts": datetime.now(UTC),
            "model_id": device["model_id"],
            "model_version": "1.0.0",
            "mapping_version": "1.0.0",
            "schema_version": "1.0.0",
            "raw_code": "",
            "payload": {"verify": "webhook-dlq"},
            "raw_ref": "",
            "replay_of": None,
            "is_current": 1,
            "ingest_version": int(time.time() * 1000),
        }
        events = EventService(
            ch,
            subs,
            audit,
            registry,
            publisher,
            webhook_timeout_s=2.0,
            webhook_max_attempts=2,
            webhook_retry_backoff_s=0.05,
            dlq_replays=dlq_replays,
            dlq_replay_batch_limit=settings.northbound_dlq_replay_batch_limit,
        )
        await events.write_event(envelope)
        await events.dispatch(envelope)
        with lock:
            attempts = len(received)
        check(attempts == 2, f"webhook retry attempts -> {attempts}")

        rows = await ch.query(
            "SELECT dlq_id, subscription_id, event_id, target_type, reason, retry_count, "
            "max_retry, status, replay_count FROM event_dlq WHERE "
            f"tenant_id = '{tenant}' AND event_id = '{event_id}' "
            "AND reason = 'subscription_delivery_failed'"
        )
        check(bool(rows), "webhook failure -> event_dlq written")
        if not rows:
            return
        dlq = rows[0]
        dlq_id = str(dlq["dlq_id"])
        check(
            int(dlq.get("retry_count") or 0) == 1 and int(dlq.get("max_retry") or 0) == 1,
            f"webhook retry_count/max_retry -> {dlq.get('retry_count')}/{dlq.get('max_retry')}",
        )
        check(
            str(dlq.get("subscription_id")) == str(subscription["subscription_id"]),
            f"event_dlq subscription_id -> {dlq.get('subscription_id')}",
        )
        check(
            str(dlq.get("event_id")) == str(event_id) and dlq.get("target_type") == "webhook",
            f"event_dlq event_id/target_type -> {dlq.get('event_id')}/{dlq.get('target_type')}",
        )
        check(dlq.get("status") == "PENDING", f"event_dlq status -> {dlq.get('status')}")

        headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
        async with httpx.AsyncClient(base_url=BASE_URL, timeout=20.0) as client:
            listed = await client.get(
                "/v1/event-dlq",
                headers=headers,
                params={
                    "reason": "subscription_delivery_failed",
                    "deviceId": str(device_id),
                    "limit": 50,
                },
            )
            listed_body = listed.json() if listed.status_code == 200 else {}
            item = next(
                (row for row in listed_body.get("items", []) if row.get("dlqId") == dlq_id),
                None,
            )
            check(
                listed.status_code == 200 and item is not None,
                f"GET /v1/event-dlq -> {listed.status_code}, found={item is not None}",
            )
            check(
                bool(item)
                and item.get("subscriptionId") == str(subscription["subscription_id"])
                and item.get("eventId") == str(event_id)
                and item.get("retryCount") == 1
                and item.get("maxRetry") == 1
                and item.get("status") == "PENDING",
                f"event_dlq 列表字段 -> {item}",
            )

            detail = await client.get(f"/v1/event-dlq/{dlq_id}", headers=headers)
            check(
                detail.status_code == 200 and detail.json().get("dlqId") == dlq_id,
                f"GET /v1/event-dlq/{{id}} -> {detail.status_code}",
            )
            missing = await client.get(f"/v1/event-dlq/{uuid4()}", headers=headers)
            check(
                missing.status_code == 404 and missing.json().get("code") == "DLQ_NOT_FOUND",
                f"GET /v1/event-dlq/{{unknown}} -> {missing.status_code}",
            )

            with lock:
                before = len(received)
            state["status"] = 200
            replay = await client.post(f"/v1/event-dlq/{dlq_id}/replay", headers=headers)
            replay_body = replay.json() if replay.status_code == 200 else {}
            with lock:
                after = len(received)
            check(
                replay.status_code == 200
                and replay_body.get("duplicate") is False
                and replay_body.get("status") == "REPLAYED",
                f"POST replay -> {replay.status_code}, {replay_body}",
            )
            check(after == before + 1, f"replay delivery count -> {before}->{after}")

            again = await client.post(f"/v1/event-dlq/{dlq_id}/replay", headers=headers)
            again_body = again.json() if again.status_code == 200 else {}
            with lock:
                after_duplicate = len(received)
            check(
                again.status_code == 200 and again_body.get("duplicate") is True and after_duplicate == after,
                f"replay idempotent -> {again.status_code}, duplicate={again_body.get('duplicate')}",
            )
            shown = await client.get(f"/v1/event-dlq/{dlq_id}", headers=headers)
            shown_status = shown.json().get("status") if shown.status_code == 200 else shown.status_code
            check(
                shown.status_code == 200 and shown.json().get("status") == "REPLAYED",
                f"event_dlq after replay status -> {shown_status}",
            )
            batch = await client.post("/v1/event-dlq/replay", headers=headers, json={"dlqIds": [dlq_id]})
            batch_body = batch.json() if batch.status_code == 200 else {}
            check(
                batch.status_code == 200 and batch_body.get("duplicates") == 1 and batch_body.get("replayed") == 0,
                f"POST batch replay duplicate -> {batch.status_code}, {batch_body}",
            )
            with lock:
                after_batch = len(received)
            check(after_batch == after, "batch duplicate replay must not redeliver")
    finally:
        for subscription_id in created:
            await subs.delete(tenant, subscription_id)
        await publisher.close()
        await ch.close()
        await db.close()
        server.shutdown()
        server.server_close()


async def verify_inbound_webhook(settings: Settings, tenant_id: str) -> None:
    """北向入站 Webhook：配置、验签、时间窗、幂等、查询与停用/删除。"""

    def sign(secret: str, path: str, timestamp: str, nonce: str, raw: bytes) -> str:
        canonical = f"POST\n{path}\n{timestamp}\n{nonce}\n{hashlib.sha256(raw).hexdigest()}"
        return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()

    check(
        settings.inbound_webhook_max_body_bytes >= 1024,
        f"inbound webhook max body -> {settings.inbound_webhook_max_body_bytes}",
    )
    check(
        settings.inbound_webhook_clock_skew_s >= 1,
        f"inbound webhook clock skew -> {settings.inbound_webhook_clock_skew_s}",
    )
    check(
        settings.inbound_webhook_nonce_ttl_s >= 1,
        f"inbound webhook nonce ttl -> {settings.inbound_webhook_nonce_ttl_s}",
    )

    from iov_sdk.infra import Postgres

    probe = Postgres(settings)
    await probe.connect()
    try:
        tables = {
            str(row["table_name"])
            for row in await probe.fetch("SELECT table_name FROM information_schema.tables WHERE table_schema='public'")
        }
        check(
            {"inbound_webhook", "inbound_webhook_delivery"}.issubset(tables),
            f"inbound webhook tables -> {sorted({'inbound_webhook', 'inbound_webhook_delivery'} & tables)}",
        )
        columns = {
            str(row["column_name"])
            for row in await probe.fetch(
                "SELECT column_name FROM information_schema.columns "
                "WHERE table_schema='public' AND table_name='inbound_webhook_delivery'"
            )
        }
        required = {
            "webhook_id",
            "idempotency_key",
            "request_digest",
            "result",
            "status",
            "received_at",
        }
        check(required.issubset(columns), f"inbound delivery columns -> {sorted(required & columns)}")
    finally:
        await probe.close()

    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    readonly = {"Authorization": f"Bearer {make_token(settings, tenant_id, ['readonly'])}"}
    name = f"verify-inbound-{uuid4().hex[:12]}"
    secret = "verify-inbound-secret-0001"
    webhook_id = ""
    created = False
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=20.0) as client:
        try:
            response = await client.post(
                "/v1/inbound-webhooks",
                headers=headers,
                json={"name": name, "description": "verify", "secret": secret},
            )
            body = response.json() if response.status_code == 201 else {}
            webhook_id = str(body.get("webhookId") or "")
            created = response.status_code == 201
            check(
                created and bool(webhook_id) and body.get("status") == "ACTIVE",
                f"POST /v1/inbound-webhooks -> {response.status_code}",
            )
            if not created:
                return

            duplicate = await client.post(
                "/v1/inbound-webhooks", headers=headers, json={"name": name, "secret": secret}
            )
            check(
                duplicate.status_code == 409 and duplicate.json().get("code") == "INBOUND_WEBHOOK_NAME_CONFLICT",
                f"duplicate inbound webhook name -> {duplicate.status_code}",
            )
            forbidden = await client.post(
                "/v1/inbound-webhooks",
                headers=readonly,
                json={"name": f"{name}-ro", "secret": secret},
            )
            check(forbidden.status_code == 403, f"readonly create inbound webhook -> {forbidden.status_code}")

            path = f"/v1/inbound-webhooks/{webhook_id}/events"
            payload = {
                "eventType": "business.order.approved",
                "idempotencyKey": f"verify-order-{uuid4().hex[:8]}",
                "data": {"orderId": "SO-VERIFY"},
            }
            raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            timestamp = str(int(time.time()))
            nonce = secrets.token_hex(12)
            event_headers = {
                "Content-Type": "application/json",
                "X-IOV-Timestamp": timestamp,
                "X-IOV-Nonce": nonce,
                "X-IOV-Signature": sign(secret, path, timestamp, nonce, raw),
            }
            accepted = await client.post(path, headers=event_headers, content=raw)
            accepted_body = accepted.json() if accepted.status_code == 201 else {}
            delivery_id = str(accepted_body.get("deliveryId") or "")
            check(
                accepted.status_code == 201
                and bool(delivery_id)
                and accepted_body.get("duplicate") is False
                and accepted_body.get("status") == "ACCEPTED",
                f"inbound signed event -> {accepted.status_code}",
            )

            repeated = await client.post(path, headers=event_headers, content=raw)
            repeated_body = repeated.json() if repeated.status_code == 200 else {}
            check(
                repeated.status_code == 200
                and repeated_body.get("duplicate") is True
                and repeated_body.get("deliveryId") == delivery_id,
                f"inbound duplicate delivery -> {repeated.status_code}",
            )

            conflict_payload = {
                "eventType": "business.order.approved",
                "idempotencyKey": payload["idempotencyKey"],
                "data": {"orderId": "SO-CONFLICT"},
            }
            conflict_raw = json.dumps(conflict_payload, ensure_ascii=False).encode("utf-8")
            conflict_nonce = secrets.token_hex(12)
            conflict = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": timestamp,
                    "X-IOV-Nonce": conflict_nonce,
                    "X-IOV-Signature": sign(secret, path, timestamp, conflict_nonce, conflict_raw),
                },
                content=conflict_raw,
            )
            check(
                conflict.status_code == 409 and conflict.json().get("code") == "INBOUND_IDEMPOTENCY_CONFLICT",
                f"inbound idempotency conflict -> {conflict.status_code}",
            )

            bad_signature = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": timestamp,
                    "X-IOV-Nonce": secrets.token_hex(12),
                    "X-IOV-Signature": "0" * 64,
                },
                content=raw,
            )
            check(
                bad_signature.status_code == 401 and bad_signature.json().get("code") == "INBOUND_SIGNATURE_INVALID",
                f"inbound bad signature -> {bad_signature.status_code}",
            )

            expired_ts = str(int(time.time()) - 3600)
            expired_nonce = secrets.token_hex(12)
            expired = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": expired_ts,
                    "X-IOV-Nonce": expired_nonce,
                    "X-IOV-Signature": sign(secret, path, expired_ts, expired_nonce, raw),
                },
                content=raw,
            )
            check(
                expired.status_code == 401 and expired.json().get("code") == "INBOUND_TIMESTAMP_INVALID",
                f"inbound expired timestamp -> {expired.status_code}",
            )

            replay_payload = {
                "eventType": "business.order.approved",
                "idempotencyKey": f"verify-replay-{uuid4().hex[:8]}",
            }
            replay_raw = json.dumps(replay_payload, ensure_ascii=False).encode("utf-8")
            replay = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": timestamp,
                    "X-IOV-Nonce": nonce,
                    "X-IOV-Signature": sign(secret, path, timestamp, nonce, replay_raw),
                },
                content=replay_raw,
            )
            check(
                replay.status_code == 401 and replay.json().get("code") == "INBOUND_REPLAY_DETECTED",
                f"inbound nonce replay -> {replay.status_code}",
            )

            missing_payload = {"eventType": "business.order.approved", "data": {}}
            missing_raw = json.dumps(missing_payload, ensure_ascii=False).encode("utf-8")
            missing_ts = str(int(time.time()))
            missing_nonce = secrets.token_hex(12)
            missing = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": missing_ts,
                    "X-IOV-Nonce": missing_nonce,
                    "X-IOV-Signature": sign(secret, path, missing_ts, missing_nonce, missing_raw),
                },
                content=missing_raw,
            )
            check(
                missing.status_code == 400 and missing.json().get("code") == "INBOUND_IDEMPOTENCY_KEY_REQUIRED",
                f"inbound missing idempotency key -> {missing.status_code}",
            )

            listed = await client.get(
                f"/v1/inbound-webhooks/{webhook_id}/deliveries",
                headers=headers,
                params={"limit": 20},
            )
            listed_body = listed.json() if listed.status_code == 200 else {}
            item = next(
                (row for row in listed_body.get("items", []) if row.get("deliveryId") == delivery_id),
                None,
            )
            check(
                listed.status_code == 200 and item is not None and item.get("status") == "ACCEPTED",
                f"GET inbound deliveries -> {listed.status_code}",
            )

            detail = await client.get(f"/v1/inbound-webhooks/{webhook_id}/deliveries/{delivery_id}", headers=headers)
            check(
                detail.status_code == 200 and detail.json().get("deliveryId") == delivery_id,
                f"GET inbound delivery -> {detail.status_code}",
            )
            unknown_delivery = await client.get(
                f"/v1/inbound-webhooks/{webhook_id}/deliveries/{uuid4()}", headers=headers
            )
            check(
                unknown_delivery.status_code == 404
                and unknown_delivery.json().get("code") == "INBOUND_DELIVERY_NOT_FOUND",
                f"GET unknown inbound delivery -> {unknown_delivery.status_code}",
            )
            unknown_hook = await client.get(f"/v1/inbound-webhooks/{uuid4()}", headers=headers)
            check(
                unknown_hook.status_code == 404 and unknown_hook.json().get("code") == "INBOUND_WEBHOOK_NOT_FOUND",
                f"GET unknown inbound webhook -> {unknown_hook.status_code}",
            )

            disabled = await client.patch(
                f"/v1/inbound-webhooks/{webhook_id}", headers=headers, json={"status": "DISABLED"}
            )
            check(
                disabled.status_code == 200 and disabled.json().get("status") == "DISABLED",
                f"PATCH inbound webhook disabled -> {disabled.status_code}",
            )
            disabled_payload = {
                "eventType": "business.order.approved",
                "idempotencyKey": f"verify-disabled-{uuid4().hex[:8]}",
            }
            disabled_raw = json.dumps(disabled_payload, ensure_ascii=False).encode("utf-8")
            disabled_ts = str(int(time.time()))
            disabled_nonce = secrets.token_hex(12)
            rejected = await client.post(
                path,
                headers={
                    "Content-Type": "application/json",
                    "X-IOV-Timestamp": disabled_ts,
                    "X-IOV-Nonce": disabled_nonce,
                    "X-IOV-Signature": sign(secret, path, disabled_ts, disabled_nonce, disabled_raw),
                },
                content=disabled_raw,
            )
            check(
                rejected.status_code == 403 and rejected.json().get("code") == "INBOUND_WEBHOOK_DISABLED",
                f"inbound disabled webhook -> {rejected.status_code}",
            )
        finally:
            if created:
                await client.delete(f"/v1/inbound-webhooks/{webhook_id}", headers=headers)
    if created:
        check(True, "inbound webhook cleanup -> deleted")


async def verify_credentials(settings: Settings, tenant_id: str) -> None:
    """北向 AK/SK 管理 API：签发、列表/详情、启停、轮换、吊销与签名验签。"""
    headers = {"Authorization": f"Bearer {make_token(settings, tenant_id)}"}
    pilot_headers = {
        "Authorization": f"Bearer {make_token(settings, str(uuid5(NAMESPACE_URL, 'iov-seed:tenant:pilot')))}"
    }
    access_key = ""
    rotated_key = ""
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10.0) as client:

        def signed(ak: str, sk: str, method: str = "GET", path: str = "/v1/devices") -> dict[str, str]:
            timestamp = str(int(time.time()))
            nonce = secrets.token_hex(8)
            canonical = f"{method}\n{path}\n{timestamp}\n{nonce}\n{hashlib.sha256(b'').hexdigest()}"
            signature = hmac.new(sk.encode(), canonical.encode(), hashlib.sha256).hexdigest()
            return {
                "X-Access-Key": ak,
                "X-Timestamp": timestamp,
                "X-Nonce": nonce,
                "X-Signature": signature,
            }

        try:
            created = await client.post(
                "/v1/credentials",
                headers=headers,
                json={
                    "actor": "verify-aksk",
                    "description": "verify lifecycle",
                    "expiresInDays": 2,
                    "roles": ["readonly"],
                    "scopes": [],
                },
            )
            body = created.json() if created.status_code == 201 else {}
            access_key = str(body.get("accessKey") or "")
            secret = str(body.get("secretKey") or "")
            check(
                created.status_code == 201
                and bool(access_key)
                and bool(secret)
                and body.get("status") == "ACTIVE"
                and bool(body.get("expiresAt")),
                f"credential create -> {created.status_code}, status={body.get('status')}",
            )

            listed = await client.get("/v1/credentials", headers=headers)
            items = listed.json().get("items", []) if listed.status_code == 200 else []
            item = next((row for row in items if row.get("accessKey") == access_key), {})
            check(
                listed.status_code == 200 and bool(item) and "secretKey" not in item and "secretHash" not in item,
                f"credential list/detail 不返回 SK -> {listed.status_code}",
            )
            detail = await client.get(f"/v1/credentials/{access_key}", headers=headers)
            detail_body = detail.json() if detail.status_code == 200 else {}
            check(
                detail.status_code == 200
                and detail_body.get("accessKey") == access_key
                and "secretKey" not in detail_body,
                f"credential detail -> {detail.status_code}",
            )

            ok_headers = signed(access_key, secret)
            allowed = await client.get("/v1/devices", headers=ok_headers)
            check(allowed.status_code == 200, f"credential aksk sign -> {allowed.status_code}")
            replayed = await client.get("/v1/devices", headers=ok_headers)
            check(
                replayed.status_code == 401 and replayed.json().get("code") == "AUTH_INVALID_TOKEN",
                f"credential nonce replay -> {replayed.status_code}",
            )
            bad = signed(access_key, secret)
            bad["X-Signature"] = "0" * 64
            invalid = await client.get("/v1/devices", headers=bad)
            check(
                invalid.status_code == 401,
                f"credential bad signature -> {invalid.status_code}",
            )

            disabled = await client.post(f"/v1/credentials/{access_key}/disable", headers=headers)
            blocked = await client.get("/v1/devices", headers=signed(access_key, secret))
            check(
                disabled.status_code == 200
                and disabled.json().get("status") == "DISABLED"
                and blocked.status_code == 401,
                f"credential disable -> {disabled.status_code}/{blocked.status_code}",
            )
            enabled = await client.post(f"/v1/credentials/{access_key}/enable", headers=headers)
            restored = await client.get("/v1/devices", headers=signed(access_key, secret))
            check(
                enabled.status_code == 200 and enabled.json().get("status") == "ACTIVE" and restored.status_code == 200,
                f"credential enable -> {enabled.status_code}/{restored.status_code}",
            )

            rotated = await client.post(
                f"/v1/credentials/{access_key}/rotate",
                headers=headers,
                json={"expiresInDays": 2},
            )
            rotated_body = rotated.json() if rotated.status_code == 201 else {}
            rotated_key = str(rotated_body.get("accessKey") or "")
            rotated_secret = str(rotated_body.get("secretKey") or "")
            old_ok = await client.get("/v1/devices", headers=signed(access_key, secret))
            new_ok = await client.get("/v1/devices", headers=signed(rotated_key, rotated_secret))
            check(
                rotated.status_code == 201
                and bool(rotated_key)
                and rotated_key != access_key
                and rotated_body.get("previous", {}).get("status") == "ROTATING"
                and old_ok.status_code == 200
                and new_ok.status_code == 200,
                f"credential rotate + 旧 SK 宽限期 -> {rotated.status_code}",
            )

            revoked = await client.post(f"/v1/credentials/{access_key}/revoke", headers=headers)
            old_denied = await client.get("/v1/devices", headers=signed(access_key, secret))
            check(
                revoked.status_code == 200
                and revoked.json().get("status") == "REVOKED"
                and old_denied.status_code == 401,
                f"credential revoke -> {revoked.status_code}/{old_denied.status_code}",
            )
            invalid_state = await client.post(f"/v1/credentials/{access_key}/enable", headers=headers)
            check(
                invalid_state.status_code == 409 and invalid_state.json().get("code") == "CREDENTIAL_INVALID_STATE",
                f"credential revoked enable -> {invalid_state.status_code}",
            )
            cross_tenant = await client.get(f"/v1/credentials/{rotated_key}", headers=pilot_headers)
            check(
                cross_tenant.status_code == 404 and cross_tenant.json().get("code") == "CREDENTIAL_NOT_FOUND",
                f"credential cross-tenant -> {cross_tenant.status_code}",
            )
        finally:
            for key in (access_key, rotated_key):
                if key:
                    await client.post(f"/v1/credentials/{key}/revoke", headers=headers)


async def verify_northbound_channels(settings: Settings, tenant_id: str) -> None:
    """北向 WebSocket / SSE / gRPC：鉴权、过滤、心跳、背压与消息格式。"""
    import grpc

    from iov_sdk.infra.repo import DeviceRegistryRepository
    from iov_sdk.modules.stream.channels import ChannelSubscriber, NorthboundChannelHub
    from iov_sdk.modules.stream.event_service import filter_matches

    check(
        settings.northbound_stream_queue_size >= 1 and settings.northbound_stream_max_connections >= 1,
        f"northbound stream config -> queue={settings.northbound_stream_queue_size} "
        f"maxConnections={settings.northbound_stream_max_connections}",
    )
    check(
        settings.northbound_stream_heartbeat_s > 0,
        "northbound stream heartbeat -> ok",
    )
    check(
        0 <= settings.northbound_stream_max_events_per_s,
        f"northbound stream rate limit -> {settings.northbound_stream_max_events_per_s}/s",
    )

    token = make_token(settings, tenant_id)
    readonly = make_token(settings, tenant_id, ["readonly"])
    vendor = make_token(settings, tenant_id, ["vendor"])
    auth_headers = {"Authorization": f"Bearer {token}"}
    device_id = uuid5(NAMESPACE_URL, "iov-seed:device:dev-th-0001")
    envelope = {
        "event_id": uuid4(),
        "tenant_id": UUID(tenant_id),
        "device_id": device_id,
        "device_key": "dev-th-0001",
        "event_type": "telemetry",
        "event_key": "verify.stream",
        "level": "info",
        "device_ts": datetime.now(UTC),
        "server_ts": datetime.now(UTC),
        "model_id": "sensor.th.v1",
        "model_version": "1.0.0",
        "mapping_version": "1.0.0",
        "schema_version": "1.0.0",
        "raw_code": "",
        "payload": {"temperature": 36.6},
        "raw_ref": "",
        "replay_of": None,
        "is_current": 1,
        "ingest_version": int(time.time() * 1000),
    }

    # 1) 过滤器语义与消息格式（不依赖 normalizer 的进程内总线验证）
    check(
        filter_matches({"eventTypes": ["alarm"]}, envelope, None) is False
        and filter_matches({"levels": ["critical"]}, envelope, None) is False
        and filter_matches({"eventTypes": ["telemetry"], "levels": ["info"]}, envelope, None) is True,
        "northbound channel filter -> eventTypes/levels 语义一致",
    )
    db = Postgres(settings)
    await db.connect()
    try:
        hub = NorthboundChannelHub(settings, DeviceRegistryRepository(db))
        subscriber = await hub.open_subscription(
            UUID(tenant_id), {"deviceIds": [str(device_id)], "eventTypes": ["telemetry"]}
        )
        other = await hub.open_subscription(UUID(tenant_id), {"deviceIds": [str(uuid4())], "eventTypes": ["telemetry"]})
        delivered = await hub.publish(envelope)
        item = await asyncio.wait_for(subscriber.queue.get(), timeout=2)
        check(
            delivered == 1
            and item.get("subscriptionId") == str(subscriber.subscription_id)
            and item["event"]["event_id"] == str(envelope["event_id"]),
            "northbound channel hub -> 命中过滤并复用 Webhook 消息格式",
        )
        check(
            other.queue.empty(),
            "northbound channel hub -> 不匹配订阅不投递",
        )
        replayed = await hub.replay_after(subscriber, str(envelope["event_id"]))
        check(replayed == [], "northbound channel hub -> Last-Event-ID 之后无新事件")
        hub.close_subscription(subscriber)
        hub.close_subscription(other)
        tiny = ChannelSubscriber(
            subscription_id=uuid4(),
            tenant_id=UUID(tenant_id),
            filter={},
            queue=asyncio.Queue(maxsize=1),
            max_events_per_s=0,
        )
        tiny.offer({"subscriptionId": "a", "event": {}})
        tiny.offer({"subscriptionId": "b", "event": {}})
        check(
            tiny.overflow and tiny.dropped == 1,
            "northbound channel hub -> 队列满标记背压",
        )
    finally:
        await db.close()

    # 2) HTTP/SSE 与权限
    async with httpx.AsyncClient(base_url=BASE_URL, timeout=10.0) as client:
        status = await client.get("/v1/streams/status", headers=auth_headers)
        body = status.json() if status.status_code == 200 else {}
        check(
            status.status_code == 200
            and body.get("channels", {}).get("websocket") is True
            and body.get("channels", {}).get("sse") is True,
            f"northbound channels status -> {body.get('channels')}",
        )
        check(
            body.get("channels", {}).get("grpc") is settings.northbound_grpc_enabled,
            f"northbound grpc status -> {body.get('channels', {}).get('grpc')}",
        )
        no_auth = await client.get("/v1/streams/sse")
        check(no_auth.status_code == 401, f"northbound sse no auth -> {no_auth.status_code}")
        forbidden = await client.get("/v1/streams/status", headers={"Authorization": f"Bearer {vendor}"})
        check(forbidden.status_code == 403, f"northbound stream vendor -> {forbidden.status_code}")
        readonly_status = await client.get("/v1/streams/status", headers={"Authorization": f"Bearer {readonly}"})
        check(
            readonly_status.status_code == 200,
            f"northbound stream readonly -> {readonly_status.status_code}",
        )

        stream_params = {"token": token, "eventTypes": "telemetry", "levels": "info"}
        async with client.stream("GET", "/v1/streams/sse", params=stream_params) as response:
            check(
                response.status_code == 200
                and response.headers.get("content-type", "").startswith("text/event-stream"),
                f"northbound sse connect -> {response.status_code}",
            )
            lines: list[str] = []
            block: list[str] = []
            async for line in response.aiter_lines():
                lines.append(line)
                if line == "":
                    if any(item.startswith("event: ready") for item in block):
                        break
                    block = []
                    continue
                block.append(line)
            payload = _sse_data(lines)
            check(
                payload is not None and bool(payload.get("subscriptionId")),
                f"northbound sse ready -> {payload}",
            )
            check(
                any(line.startswith("retry:") for line in lines),
                "northbound sse retry -> present",
            )

        # AK/SK 走 query（浏览器 EventSource 无法设置请求头）
        from iov_sdk.infra import RedisStore
        from iov_sdk.infra.repo import ApiCredentialRepository
        from iov_sdk.modules.iam import CredentialService

        redis = RedisStore(settings)
        await redis.connect()
        try:
            credentials = CredentialService(
                ApiCredentialRepository(db_conn := Postgres(settings)),
                redis,
                settings,
                AuditRepository(db_conn, settings.audit_hmac_key),
            )
            await db_conn.connect()
            issued = await credentials.issue(UUID(tenant_id), actor="verify-stream", roles=["readonly"], scopes=[])
            timestamp = str(int(time.time()))
            nonce = secrets.token_hex(8)
            canonical = f"GET\n/v1/streams/sse\n{timestamp}\n{nonce}\n{hashlib.sha256(b'').hexdigest()}"
            signature = hmac.new(issued["secretKey"].encode(), canonical.encode(), hashlib.sha256).hexdigest()
            aksk_params = {
                "accessKey": issued["accessKey"],
                "signature": signature,
                "timestamp": timestamp,
                "nonce": nonce,
            }
            async with client.stream("GET", "/v1/streams/sse", params=aksk_params) as response:
                check(
                    response.status_code == 200,
                    f"northbound sse aksk -> {response.status_code}",
                )
                async for line in response.aiter_lines():
                    if line.startswith("event: ready"):
                        break
            await credentials.revoke(UUID(tenant_id), issued["accessKey"], actor="verify-stream")
            await db_conn.close()
        finally:
            await redis.close()

    # 3) WebSocket 握手、消息与权限
    import websockets

    ws_base = "ws://127.0.0.1:8080/v1/streams/ws"
    ws_url = f"{ws_base}?token={quote(token)}&eventTypes=telemetry&levels=info"
    async with websockets.connect(ws_url) as ws:
        first = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
        check(
            first.get("type") == "subscribed" and bool(first.get("subscriptionId")),
            f"northbound ws subscribed -> {first.get('type')}",
        )
        await ws.send(json.dumps({"type": "ping", "ts": 123}))
        pong = None
        for _ in range(3):
            message = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
            if message.get("type") == "pong":
                pong = message
                break
        check(pong is not None and pong.get("ts") == 123, f"northbound ws pong -> {pong}")
        await ws.send(json.dumps({"type": "subscribe", "filter": {"eventTypes": ["alarm"], "levels": ["critical"]}}))
        resubscribed = None
        for _ in range(3):
            message = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
            if message.get("type") == "subscribed":
                resubscribed = message
                break
        check(
            resubscribed is not None and resubscribed.get("filter", {}).get("eventTypes") == ["alarm"],
            f"northbound ws resubscribe -> {resubscribed}",
        )
    try:
        async with websockets.connect(ws_base) as ws:
            denied = json.loads(await asyncio.wait_for(ws.recv(), timeout=5))
            check(
                denied.get("type") == "error" and (denied.get("error") or {}).get("code") == "AUTH_INVALID_TOKEN",
                f"northbound ws no auth -> {denied.get('error')}",
            )
    except Exception as exc:  # noqa: BLE001 - 握手阶段拒绝
        check(False, f"northbound ws no auth -> {exc}")

    # 4) gRPC：Ping 鉴权 + StreamEvents 首帧
    if not settings.northbound_grpc_enabled:
        check(True, "northbound grpc -> 未启用，跳过协议校验")
        return
    channel = grpc.aio.insecure_channel(f"127.0.0.1:{settings.northbound_grpc_port}")
    ping_path = "/iov.northbound.v1.NorthboundService/Ping"
    stream_path = "/iov.northbound.v1.NorthboundService/StreamEvents"
    encode = lambda value: json.dumps(value).encode("utf-8")  # noqa: E731
    decode = lambda value: json.loads(value.decode("utf-8"))  # noqa: E731
    try:
        ping = channel.unary_unary(ping_path, request_serializer=encode, response_deserializer=decode)
        response = await ping({}, metadata=(("authorization", f"Bearer {token}"),), timeout=5)
        check(
            response.get("status") == "ok",
            f"northbound grpc ping -> {response.get('status')}",
        )
        try:
            await ping({}, timeout=5)
            check(False, "northbound grpc no auth -> 应拒绝")
        except grpc.RpcError as exc:
            check(
                exc.code() == grpc.StatusCode.UNAUTHENTICATED,
                f"northbound grpc no auth -> {exc.code()}",
            )
        stream = channel.unary_stream(stream_path, request_serializer=encode, response_deserializer=decode)
        call = stream(
            {"filter": {"eventTypes": ["telemetry"]}},
            metadata=(("authorization", f"Bearer {token}"),),
        )
        first = await asyncio.wait_for(call.read(), timeout=5)
        check(
            first.get("type") == "ready" and bool(first.get("subscriptionId")),
            f"northbound grpc ready -> {first.get('type')}",
        )
        call.cancel()
    finally:
        await channel.close()


def _sse_data(lines: list[str]) -> dict[str, Any] | None:
    for line in lines:
        if line.startswith("data: "):
            try:
                return json.loads(line[6:])
            except json.JSONDecodeError:
                return None
    return None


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
        chain = await AuditRepository(db, settings.audit_hmac_key).verify(uuid5(NAMESPACE_URL, "iov-seed:tenant:demo"))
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
            hs_verifier = TokenVerifier(settings.model_copy(update={"jwt_verify_mode": "hs256"}), redis_store)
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
    await verify_delete_admin(settings, tenant_id)
    await verify_device_certificates(settings, tenant_id)
    await verify_command_replies(settings, tenant_id)
    await verify_edge_agent(settings, tenant_id)
    await verify_direct_ingest(settings, tenant_id)
    await verify_raw_consumption(settings, tenant_id)
    await verify_gateways(settings, tenant_id)
    await verify_driver_runtime(settings, tenant_id)
    await verify_northbound_mqtt(settings, tenant_id)
    await verify_northbound_webhook_dlq(settings, tenant_id)
    await verify_inbound_webhook(settings, tenant_id)
    await verify_credentials(settings, tenant_id)
    await verify_northbound_channels(settings, tenant_id)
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
