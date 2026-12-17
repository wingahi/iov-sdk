"""IOV-SDK 本地部署初始化脚本（可重复执行）。

职责：
1. 应用 PostgreSQL / ClickHouse DDL（IF NOT EXISTS，幂等）；
2. 创建 Redpanda Topic、S3 Bucket（SeaweedFS S3 Gateway）；
3. 写入覆盖主要业务对象的演示数据（固定 UUID + ON CONFLICT DO NOTHING）；
4. 写入审计哈希链（按租户串链，已存在则跳过）与 ClickHouse 事件/告警样本；
5. 刷新 CRL 时间戳（真实环境应由同步任务持续写入，本脚本用于本地启动基线）。

说明：本脚本仅用于开发/演示环境，凭据来自 backend/deploy/iov.env。
"""

from __future__ import annotations

import asyncio
import hashlib
import ipaddress
import json
import sys
import time
from datetime import UTC, datetime, timedelta
from datetime import time as dtime
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, UUID, uuid5

import asyncpg
import boto3
import redis.asyncio as aioredis
from botocore.exceptions import ClientError

from iov_sdk.infra import ClickHouseClient, Postgres
from iov_sdk.infra.repo.audit import AuditRepository
from iov_sdk.modules.iam import ensure_ca_files
from iov_sdk.settings import Settings

APP_DIR = Path(__file__).resolve().parent.parent
MIGRATIONS = APP_DIR / "migrations"


def uid(name: str) -> UUID:
    return uuid5(NAMESPACE_URL, f"iov-seed:{name}")


def log(message: str) -> None:
    print(f"[seed] {message}", flush=True)


# ---------------------------------------------------------------------------
# 基础设施初始化
# ---------------------------------------------------------------------------


async def run_pg_sql(conn: asyncpg.Connection, sql_text: str) -> None:
    for statement in sql_text.split(";"):
        body = "\n".join(line for line in statement.splitlines() if not line.strip().startswith("--")).strip()
        if body:
            await conn.execute(body)


async def ensure_postgres(dsn: str) -> None:
    conn = await asyncpg.connect(dsn)
    try:
        for version in (
            "001_init.sql",
            "003_lifecycle_config_delivery.sql",
            "004_device_certificates.sql",
            "005_edge_agent.sql",
            "006_command_reply.sql",
            "007_driver_runtime.sql",
            "008_device_ingest.sql",
            "009_gateway_protocols.sql",
            "010_northbound_dlq_replay.sql",
            "012_inbound_webhook.sql",
            "013_api_credential_lifecycle.sql",
            "014_raw_consumption.sql",
            "015_export_cancel.sql",
        ):
            path = MIGRATIONS / version
            await run_pg_sql(conn, path.read_text(encoding="utf-8"))
            log(f"applied PostgreSQL migration {version}")
    finally:
        await conn.close()


def ensure_device_ca(settings: Settings) -> None:
    if settings.device_ca_cert_pem and settings.device_ca_key_pem:
        log("device CA loaded from inline PEM")
        return
    if not (settings.device_ca_cert_file and settings.device_ca_key_file):
        raise RuntimeError("设备 CA 未配置：需要 IOV_DEVICE_CA_CERT_FILE / IOV_DEVICE_CA_KEY_FILE")
    ca = ensure_ca_files(settings.device_ca_cert_file, settings.device_ca_key_file)
    log(f"device CA ready subject={ca.certificate.subject.rfc4514_string()} fingerprint={ca.fingerprint_sha256}")


async def ensure_clickhouse(settings: Settings) -> None:
    client = ClickHouseClient(settings, database="default")
    try:
        for version in ("002_clickhouse.sql", "011_clickhouse_event_dlq.sql"):
            text = (MIGRATIONS / version).read_text(encoding="utf-8")
            for statement in text.split(";"):
                body = "\n".join(line for line in statement.splitlines() if not line.strip().startswith("--")).strip()
                if body:
                    await client.command(body)
            log(f"applied ClickHouse migration {version}")
    finally:
        await client.close()


async def ensure_kafka(brokers: str) -> None:
    from aiokafka.admin import AIOKafkaAdminClient, NewTopic

    topics = ["iov.raw", "iov.std", "iov.alarm", "iov.cmd", "iov.dlq", "iov.audit"]
    for attempt in range(1, 31):
        try:
            admin = AIOKafkaAdminClient(bootstrap_servers=brokers.split(","))
            await admin.start()
            try:
                await admin.create_topics([NewTopic(name, num_partitions=3, replication_factor=1) for name in topics])
                log(f"created Kafka topics: {', '.join(topics)}")
            except Exception as exc:  # noqa: BLE001 - 已存在时忽略
                if "already exists" not in str(exc).lower():
                    raise
            finally:
                await admin.close()
            return
        except Exception as exc:  # noqa: BLE001
            if attempt == 30:
                raise
            log(f"waiting for redpanda ({attempt}/30): {exc}")
            await asyncio.sleep(2)


def ensure_buckets(settings: Settings) -> None:
    client = boto3.client(
        "s3",
        endpoint_url=settings.s3_endpoint,
        region_name=settings.s3_region,
        aws_access_key_id=settings.s3_access_key,
        aws_secret_access_key=settings.s3_secret_key,
        config=boto3.session.Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )
    for attempt in range(1, 31):
        try:
            for bucket in (
                settings.s3_bucket_raw,
                settings.s3_bucket_archive,
                settings.s3_bucket_worm,
            ):
                try:
                    client.head_bucket(Bucket=bucket)
                except ClientError:
                    client.create_bucket(Bucket=bucket)
                    log(f"created bucket {bucket}")
            # 复跑时覆盖同一对象，验证对象存储读写链路
            client.put_object(
                Bucket=settings.s3_bucket_raw,
                Key="seed/demo-device.json",
                Body=json.dumps(
                    {"seed": True, "deviceKey": "dev-cam-0001", "payload": {"temperature": 23.5}},
                    ensure_ascii=False,
                ).encode("utf-8"),
                ContentType="application/json",
            )
            log("uploaded seed object to iov-raw")
            return
        except Exception as exc:  # noqa: BLE001 - 等待对象存储就绪
            if attempt == 30:
                raise
            log(f"waiting for object store ({attempt}/30): {exc}")
            time.sleep(2)


async def refresh_crl(settings: Settings) -> None:
    client = aioredis.from_url(settings.redis_url)
    try:
        await client.set("auth:crl:updated_at", str(time.time()))
        await client.set("seed:mapping:version", "1.0.0")
    finally:
        await client.aclose()
    log("refreshed auth:crl:updated_at")


# ---------------------------------------------------------------------------
# 关系数据
# ---------------------------------------------------------------------------


async def seed_relational(db: Postgres, settings: Settings) -> None:
    demo = uid("tenant:demo")
    pilot = uid("tenant:pilot")

    async with db.transaction() as conn:
        for tenant_id, name, status in (
            (demo, "演示租户（Demo）", "ACTIVE"),
            (pilot, "试点租户（Pilot）", "ACTIVE"),
        ):
            await conn.execute(
                """
                INSERT INTO tenant (tenant_id, name, status, quotas)
                VALUES ($1, $2, $3, $4)
                ON CONFLICT (tenant_id) DO NOTHING
                """,
                tenant_id,
                name,
                status,
                {
                    "devices": 1000,
                    "connections": 1200,
                    "qps": 5000,
                    "storage_bytes": 53687091200,
                    "commands": 10000,
                },
            )

        for cell_id, region, endpoint in (
            ("cell-a", "cn-east-1", {"url": "http://backend:8080"}),
            ("cell-b", "cn-east-1", {"url": "http://backend-b:8080"}),
        ):
            await conn.execute(
                """
                INSERT INTO cell (cell_id, region, status, endpoint, capacity, epoch)
                VALUES ($1, $2, 'ACTIVE', $3, $4, 1)
                ON CONFLICT (cell_id) DO NOTHING
                """,
                cell_id,
                region,
                endpoint,
                {"weight": 1},
            )

        # ---------------- 厂商 / 型号 ----------------
        vendors = [
            ("vendor:acme", demo, "ACME 影像", "张工", "2.3.1", ["RTSP", "ONVIF"]),
            ("vendor:bosch", demo, "Bosch 传感", "李工", "1.8.0", ["MQTT"]),
            ("vendor:hikvision", demo, "海康接入", "王工", "3.1.2", ["RTSP", "GB28181"]),
            ("vendor:pilot", pilot, "试点厂商", "赵工", "0.9.0", ["MQTT"]),
        ]
        for key, tenant_id, name, contact, sdk_version, protocols in vendors:
            await conn.execute(
                """
                INSERT INTO vendor
                    (vendor_id, tenant_id, name, contact, sdk_version, license_terms,
                     protocols, compatibility)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8)
                ON CONFLICT (vendor_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                name,
                contact,
                sdk_version,
                "本地演示授权",
                protocols,
                {"platform": ">=4.2.0"},
            )

        device_models = [
            ("dm:cam-4k", demo, uid("vendor:acme"), "4K 摄像机", "camera", "RTSP", ["video", "ptz"], "1.0.0"),
            ("dm:radar-77", demo, uid("vendor:bosch"), "77GHz 雷达", "radar", "MQTT", ["distance"], "2.1.0"),
            ("dm:gw-lte", demo, uid("vendor:hikvision"), "LTE 网关", "gateway", "MQTT", ["uplink"], "1.2.0"),
            (
                "dm:th-sensor",
                demo,
                uid("vendor:acme"),
                "温湿度传感器",
                "sensor",
                "MQTT",
                ["temperature", "humidity"],
                "1.0.0",
            ),
            ("dm:pilot-gw", pilot, uid("vendor:pilot"), "试点网关", "gateway", "MQTT", ["uplink"], "0.1.0"),
        ]
        for key, tenant_id, vendor_id, name, device_type, protocol, caps, version in device_models:
            await conn.execute(
                """
                INSERT INTO device_model
                    (model_id, tenant_id, vendor_id, name, device_type, protocol,
                     capabilities, firmware_range, model_version)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT (model_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                vendor_id,
                name,
                device_type,
                protocol,
                caps,
                "1.0.0 - 2.0.0",
                version,
            )

        # ---------------- 站点 / 房间 / 资产 ----------------
        site_a = uid("site:hospital-a")
        site_b = uid("site:hospital-b")
        for site_id, tenant_id, name, site_type in (
            (site_a, demo, "院区 A", "HOSPITAL"),
            (site_b, demo, "院区 B", "HOSPITAL"),
        ):
            await conn.execute(
                """
                INSERT INTO site (site_id, tenant_id, name, type)
                VALUES ($1,$2,$3,$4)
                ON CONFLICT (site_id) DO NOTHING
                """,
                site_id,
                tenant_id,
                name,
                site_type,
            )
        rooms = [
            ("room:a-101", demo, site_a, "一病区", "101 病房"),
            ("room:a-205", demo, site_a, "二病区", "205 病房"),
            ("room:b-301", demo, site_b, "三病区", "301 病房"),
        ]
        for key, tenant_id, site_id, ward, name in rooms:
            await conn.execute(
                """
                INSERT INTO room (room_id, tenant_id, site_id, ward, name)
                VALUES ($1,$2,$3,$4,$5)
                ON CONFLICT (room_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                site_id,
                ward,
                name,
            )
        for key, tenant_id, asset_no, location in (
            ("asset:cam-001", demo, "AST-0001", "A 栋 1 层"),
            ("asset:radar-001", demo, "AST-0002", "A 栋 2 层"),
        ):
            await conn.execute(
                """
                INSERT INTO asset (asset_id, tenant_id, asset_no, location, status)
                VALUES ($1,$2,$3,$4,'IN_SERVICE')
                ON CONFLICT (asset_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                asset_no,
                location,
            )

        # ---------------- 驱动 ----------------
        drivers = [
            ("driver:onvif", "onvif-driver", "ONVIF", "1.4.0", "onvif"),
            ("driver:mqtt", "mqtt-driver", "MQTT", "2.0.1", "mqtt"),
            ("driver:gb28181", "gb28181-driver", "GB28181", "1.1.0", "gb28181"),
            ("driver:pilot", "pilot-driver", "MQTT", "0.1.0", "mqtt"),
        ]
        for key, driver_key, protocol, version, proto_slug in drivers:
            driver_id = uid(key)
            await conn.execute(
                """
                INSERT INTO driver
                    (driver_id, driver_key, protocol, current_version, compatibility, signature)
                VALUES ($1,$2,$3,$4,$5,$6)
                ON CONFLICT (driver_id) DO NOTHING
                """,
                driver_id,
                driver_key,
                protocol,
                version,
                {"platform": ">=4.2.0"},
                {"alg": "hmac-sha256", "value": "seed-signature"},
            )
            await conn.execute(
                """
                INSERT INTO driver_version (driver_id, version, manifest, runtime, status)
                VALUES ($1,$2,$3,$4,'READY')
                ON CONFLICT (driver_id, version) DO NOTHING
                """,
                driver_id,
                version,
                {
                    "driverId": driver_key,
                    "version": version,
                    "protocol": protocol,
                    "entrypoint": f"/opt/{proto_slug}/main",
                    "runtime": f"oci://registry.local/iov/{proto_slug}:{version}",
                    "ipcVersion": "1.0",
                    "resources": {"cpu": "0.5", "memory": "512Mi"},
                    "network": {"allow": ["10.20.0.0/24:1883"]},
                    "deviceAccess": {"serial": [], "usb": []},
                    "compatibility": {"platform": ">=4.2.0", "models": []},
                    "signature": {"alg": "hmac-sha256", "value": "seed-signature"},
                },
                f"oci://registry.local/iov/{proto_slug}:{version}",
            )
        for key, cell_id in (("driver:onvif", "cell-a"), ("driver:mqtt", "cell-b")):
            instance_id = uid(f"driver-instance:{key}:{cell_id}")
            await conn.execute(
                """
                INSERT INTO driver_instance (instance_id, driver_id, version, cell_id, state)
                VALUES ($1,$2,$3,$4,'RUNNING')
                ON CONFLICT (instance_id) DO NOTHING
                """,
                instance_id,
                uid(key),
                "1.4.0" if key.endswith("onvif") else "2.0.1",
                cell_id,
            )
            await conn.execute(
                """
                INSERT INTO driver_health (instance_id, state, metrics)
                VALUES ($1,'RUNNING',$2)
                """,
                instance_id,
                {"cpu": 0.12, "memoryMb": 180, "restarts": 0},
            )

        # ---------------- 物模型 ----------------
        model_specs = [
            (
                "model:camera",
                "camera.v1",
                "camera",
                {
                    "properties": [
                        {"key": "video.online", "name": "在线状态", "type": "bool", "access": "r"},
                        {"key": "video.bitrate", "name": "码率", "type": "int", "unit": "kbps", "access": "r"},
                    ],
                    "events": [
                        {"key": "motion.detected", "name": "移动侦测", "level": "warning", "dedupeWindowSec": 60},
                    ],
                    "services": [
                        {
                            "key": "ptz.move",
                            "name": "云台控制",
                            "timeoutMs": 5000,
                            "idempotency": "required",
                            "asyncReply": True,
                        },
                    ],
                },
            ),
            (
                "model:sensor",
                "sensor.th.v1",
                "sensor",
                {
                    "properties": [
                        {"key": "temperature", "name": "温度", "type": "float", "unit": "C", "access": "r"},
                        {"key": "humidity", "name": "湿度", "type": "float", "unit": "%", "access": "r"},
                        {
                            "key": "mode",
                            "name": "模式",
                            "type": "enum",
                            "enum": {"0": "normal", "1": "boost"},
                            "access": "rw",
                        },
                    ],
                    "events": [
                        {"key": "overheat", "name": "温度过高", "level": "critical", "dedupeWindowSec": 300},
                    ],
                    "services": [
                        {
                            "key": "calibrate",
                            "name": "校准",
                            "timeoutMs": 10000,
                            "idempotency": "optional",
                            "asyncReply": True,
                        },
                    ],
                },
            ),
            (
                "model:gateway",
                "gateway.lte.v1",
                "gateway",
                {
                    "properties": [
                        {"key": "uplink.rssi", "name": "信号强度", "type": "int", "unit": "dBm", "access": "r"},
                    ],
                    "events": [
                        {"key": "uplink.lost", "name": "上行中断", "level": "major", "dedupeWindowSec": 120},
                    ],
                    "services": [
                        {
                            "key": "reboot",
                            "name": "重启",
                            "timeoutMs": 15000,
                            "idempotency": "required",
                            "asyncReply": True,
                        },
                    ],
                },
            ),
            (
                "model:pilot",
                "pilot.gw.v1",
                "gateway",
                {
                    "properties": [
                        {"key": "uplink.rssi", "name": "信号强度", "type": "int", "unit": "dBm", "access": "r"},
                    ],
                    "events": [],
                    "services": [],
                },
            ),
        ]
        for key, model_id, product_key, spec in model_specs:
            tenant_id = pilot if key == "model:pilot" else demo
            await conn.execute(
                """
                INSERT INTO model_definition
                    (definition_id, tenant_id, model_id, product_key, model_version,
                     schema_version, spec, status, published_at)
                VALUES ($1,$2,$3,$4,'1.0.0','1.0.0',$5,'PUBLISHED', now())
                ON CONFLICT (definition_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                model_id,
                product_key,
                spec,
            )

        # ---------------- 映射与字典 ----------------
        await conn.execute(
            """
            INSERT INTO mapping_dictionary (tenant_id, name, version, entries)
            VALUES ($1,'alarm_code_map','1.0.0',$2)
            ON CONFLICT (tenant_id, name, version) DO NOTHING
            """,
            demo,
            {"A001": "overheat", "A002": "motion", "A003": "uplink_lost"},
        )
        mappings = [
            (
                "mapping:camera",
                demo,
                "camera.mapping",
                "camera.v1",
                {"type": "model", "modelId": "camera.v1"},
                [
                    {"source": "$video.online", "target": "video.online"},
                    {"source": "$video.bitrate", "target": "video.bitrate", "transform": "int(value)"},
                    {"source": "$alarm.code", "target": "alarm.code", "lookup": "alarm_code_map"},
                ],
            ),
            (
                "mapping:sensor",
                demo,
                "sensor.mapping",
                "sensor.th.v1",
                {"type": "model", "modelId": "sensor.th.v1"},
                [
                    {"source": "$temperature", "target": "temperature", "transform": "float(value)"},
                    {"source": "$humidity", "target": "humidity", "transform": "float(value)"},
                    {"source": "$mode", "target": "mode", "enum": {"0": "normal", "1": "boost"}},
                ],
            ),
            (
                "mapping:gateway",
                demo,
                "gateway.mapping",
                "gateway.lte.v1",
                {"type": "tenant"},
                [
                    {"source": "$rssi", "target": "uplink.rssi", "transform": "int(value)"},
                ],
            ),
            (
                "mapping:pilot",
                pilot,
                "pilot.mapping",
                "pilot.gw.v1",
                {"type": "model", "modelId": "pilot.gw.v1"},
                [{"source": "$rssi", "target": "uplink.rssi", "transform": "int(value)"}],
            ),
        ]
        for key, tenant_id, mapping_key, model_id, scope, rules in mappings:
            await conn.execute(
                """
                INSERT INTO mapping
                    (mapping_id, tenant_id, mapping_key, mapping_version, model_id, scope, rules, status)
                VALUES ($1,$2,$3,'1.0.0',$4,$5,$6,'ACTIVE')
                ON CONFLICT (mapping_id) DO NOTHING
                """,
                uid(key),
                tenant_id,
                mapping_key,
                model_id,
                scope,
                rules,
            )

        # ---------------- 设备 ----------------
        devices = [
            (
                "dev-cam-0001",
                demo,
                "dm:cam-4k",
                "mapping:camera",
                "driver:onvif",
                site_a,
                "room:a-101",
                "asset:cam-001",
                "ACTIVE",
                "cell-a",
                3,
                "10.20.1.11",
            ),
            (
                "dev-cam-0002",
                demo,
                "dm:cam-4k",
                "mapping:camera",
                "driver:onvif",
                site_a,
                "room:a-101",
                None,
                "ACTIVE",
                "cell-a",
                2,
                "10.20.1.12",
            ),
            (
                "dev-radar-0001",
                demo,
                "dm:radar-77",
                "mapping:gateway",
                "driver:mqtt",
                site_b,
                "room:b-301",
                "asset:radar-001",
                "ACTIVE",
                "cell-b",
                5,
                "10.20.2.21",
            ),
            (
                "dev-th-0001",
                demo,
                "dm:th-sensor",
                "mapping:sensor",
                "driver:mqtt",
                site_a,
                "room:a-205",
                None,
                "ACTIVE",
                "cell-a",
                7,
                "10.20.1.31",
            ),
            (
                "dev-th-0002",
                demo,
                "dm:th-sensor",
                "mapping:sensor",
                "driver:mqtt",
                site_a,
                "room:a-205",
                None,
                "DEGRADED",
                "cell-a",
                2,
                "10.20.1.32",
            ),
            (
                "dev-gw-0001",
                demo,
                "dm:gw-lte",
                "mapping:gateway",
                "driver:mqtt",
                site_b,
                "room:b-301",
                None,
                "OFFLINE",
                "cell-b",
                1,
                "10.20.2.41",
            ),
            (
                "dev-cam-0003",
                demo,
                "dm:cam-4k",
                "mapping:camera",
                "driver:onvif",
                site_b,
                None,
                None,
                "REGISTERED",
                "cell-b",
                0,
                "10.20.2.13",
            ),
            (
                "dev-th-0003",
                demo,
                "dm:th-sensor",
                "mapping:sensor",
                "driver:mqtt",
                site_a,
                None,
                None,
                "ACTIVE",
                "cell-a",
                4,
                "10.20.1.33",
            ),
            (
                "dev-cam-0004",
                demo,
                "dm:cam-4k",
                "mapping:camera",
                "driver:onvif",
                site_a,
                None,
                None,
                "MIGRATING",
                "cell-b",
                6,
                "10.20.1.14",
            ),
            (
                "dev-th-0004",
                demo,
                "dm:th-sensor",
                "mapping:sensor",
                "driver:mqtt",
                site_b,
                None,
                None,
                "RETIRED",
                "cell-b",
                9,
                "10.20.2.34",
            ),
            (
                "dev-radar-0002",
                demo,
                "dm:radar-77",
                "mapping:gateway",
                "driver:mqtt",
                site_b,
                None,
                None,
                "ACTIVE",
                "cell-b",
                2,
                "10.20.2.22",
            ),
            (
                "dev-gw-0002",
                demo,
                "dm:gw-lte",
                "mapping:gateway",
                "driver:mqtt",
                site_a,
                None,
                None,
                "REGISTERED",
                "cell-a",
                0,
                "10.20.1.42",
            ),
            (
                "pilot-dev-0001",
                pilot,
                "dm:pilot-gw",
                "mapping:pilot",
                "driver:pilot",
                None,
                None,
                None,
                "ACTIVE",
                "cell-a",
                1,
                "10.30.0.11",
            ),
            (
                "pilot-dev-0002",
                pilot,
                "dm:pilot-gw",
                "mapping:pilot",
                "driver:pilot",
                None,
                None,
                None,
                "OFFLINE",
                "cell-a",
                1,
                "10.30.0.12",
            ),
        ]
        now = datetime.now(UTC)
        for index, item in enumerate(devices, start=1):
            (
                device_key,
                tenant_id,
                model_key,
                mapping_key,
                driver_key,
                site_id,
                room_id,
                asset_id,
                status,
                cell_id,
                epoch,
                ip,
            ) = item
            device_id = uid(f"device:{device_key}")
            await conn.execute(
                """
                INSERT INTO device
                    (device_id, device_key, tenant_id, driver_id, model_id, mapping_id,
                     site_id, room_id, asset_id, firmware_version, cell_id, status, epoch,
                     install_location, ip, contact, labels, last_heartbeat_at,
                     heartbeat_interval_s, deleted_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,NULL)
                ON CONFLICT (tenant_id, device_id) DO UPDATE SET
                    device_key = EXCLUDED.device_key,
                    driver_id = EXCLUDED.driver_id,
                    model_id = EXCLUDED.model_id,
                    mapping_id = EXCLUDED.mapping_id,
                    site_id = EXCLUDED.site_id,
                    room_id = EXCLUDED.room_id,
                    asset_id = EXCLUDED.asset_id,
                    firmware_version = EXCLUDED.firmware_version,
                    cell_id = EXCLUDED.cell_id,
                    status = EXCLUDED.status,
                    epoch = EXCLUDED.epoch,
                    install_location = EXCLUDED.install_location,
                    ip = EXCLUDED.ip,
                    contact = EXCLUDED.contact,
                    labels = EXCLUDED.labels,
                    last_heartbeat_at = EXCLUDED.last_heartbeat_at,
                    heartbeat_interval_s = EXCLUDED.heartbeat_interval_s,
                    deleted_at = NULL,
                    updated_at = now()
                """,
                device_id,
                device_key,
                tenant_id,
                uid(driver_key),
                uid(model_key),
                uid(mapping_key),
                site_id,
                uid(room_id) if room_id else None,
                uid(asset_id) if asset_id else None,
                "1.4.0",
                cell_id,
                status,
                epoch,
                f"{device_key} 安装位置",
                ipaddress.ip_address(ip),
                "值班室 400-000-0000",
                {"env": "demo", "index": str(index)},
                None if status in ("OFFLINE", "RETIRED") else now,
                600 if status in ("ACTIVE", "DEGRADED") else 60,
            )
            await conn.execute(
                """
                INSERT INTO device_identity (device_id, tenant_id, auth_type, secret_hash)
                VALUES ($1,$2,'SECRET',$3)
                ON CONFLICT (tenant_id, device_id) DO NOTHING
                """,
                device_id,
                tenant_id,
                hashlib.sha256(f"secret:{device_key}".encode()).hexdigest(),
            )
            await conn.execute(
                """
                INSERT INTO device_lease (tenant_id, device_id, cell_id, epoch, lease_expiry)
                VALUES ($1,$2,$3,$4, now() + interval '1 hour')
                ON CONFLICT (tenant_id, device_id) DO NOTHING
                """,
                tenant_id,
                device_id,
                cell_id,
                epoch,
            )
            for tag_key, tag_value in (("environment", "demo"), ("rack", f"R-{index:02d}")):
                await conn.execute(
                    """
                    INSERT INTO device_tag (tenant_id, device_id, key, value)
                    VALUES ($1,$2,$3,$4)
                    ON CONFLICT (tenant_id, device_id, key) DO NOTHING
                    """,
                    tenant_id,
                    device_id,
                    tag_key,
                    tag_value,
                )

        await conn.execute(
            """
            INSERT INTO device_topology (tenant_id, parent_id, child_id, relation)
            VALUES ($1,$2,$3,'GATEWAY')
            ON CONFLICT DO NOTHING
            """,
            demo,
            uid("device:dev-gw-0001"),
            uid("device:dev-th-0001"),
        )

        # ---------------- 指令 ----------------
        command_rows = [
            ("cmd:0001", "dev-th-0001", "calibrate", "SUCCEEDED", {"offset": 0.5}),
            ("cmd:0002", "dev-th-0001", "calibrate", "TIMEOUT", {"offset": 0.2}),
            ("cmd:0003", "dev-cam-0001", "ptz.move", "QUEUED", {"pan": 30, "tilt": 5}),
            ("cmd:0004", "dev-cam-0001", "ptz.move", "FAILED", {"pan": 90, "tilt": 0}),
            ("cmd:0005", "dev-gw-0001", "reboot", "REJECTED", {"delay": 0}),
        ]
        for key, device_key, service, state, params in command_rows:
            command_id = uid(f"command:{key}")
            payload_hash = hashlib.sha256(
                json.dumps(params, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            await conn.execute(
                """
                INSERT INTO command
                    (command_id, tenant_id, device_id, service, params, state, attempt,
                     timeout_ms, idempotency_key, payload_hash, expires_at, cell_id, epoch,
                     error, terminal_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)
                ON CONFLICT (command_id) DO NOTHING
                """,
                command_id,
                demo,
                uid(f"device:{device_key}"),
                service,
                params,
                state,
                1,
                10000,
                f"seed-{key}",
                payload_hash,
                now + timedelta(minutes=30),
                "cell-a",
                3,
                None if state not in ("FAILED", "REJECTED", "TIMEOUT") else {"code": "DEVICE_ERROR"},
                None if state in ("QUEUED", "SENT", "ACKED", "RUNNING") else now,
            )
            await conn.execute(
                """
                INSERT INTO command_outbox (command_id, tenant_id, device_id, topic, payload, status)
                VALUES ($1,$2,$3,'iov.cmd',$4,$5)
                ON CONFLICT (command_id) DO NOTHING
                """,
                command_id,
                demo,
                uid(f"device:{device_key}"),
                {"commandId": str(command_id), "service": service, "params": params},
                "PENDING" if state == "QUEUED" else "SENT",
            )

        # ---------------- 配置版本 ----------------
        configs = [
            ("config:1", "1.0.0", 1, "ACTIVE", {"telemetry_interval_s": 30}),
            ("config:2", "1.1.0", 2, "CANARY", {"telemetry_interval_s": 15, "canary_percent": 5}),
            ("config:3", "1.2.0", 3, "ROLLED_BACK", {"telemetry_interval_s": 10}),
        ]
        for key, version, revision, status, payload in configs:
            await conn.execute(
                """
                INSERT INTO config_version
                    (version_id, tenant_id, version, revision, scope, payload, status,
                     signature, published_at)
                VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
                ON CONFLICT (version_id) DO NOTHING
                """,
                uid(key),
                demo,
                version,
                revision,
                {"percent": 100, "cellId": "cell-a"},
                payload,
                status,
                "seed-signature",
                now - timedelta(hours=revision),
            )

        # ---------------- 订阅 ----------------
        for index, (target_type, topic, url) in enumerate(
            (
                ("mqtt", "iov/std/demo", None),
                ("webhook", None, "https://example.com/iov/hook"),
                ("mqtt", "iov/alarm/demo", None),
            ),
            start=1,
        ):
            await conn.execute(
                """
                INSERT INTO subscription (subscription_id, tenant_id, filter, target, cursor)
                VALUES ($1,$2,$3,$4,NULL)
                ON CONFLICT (subscription_id) DO NOTHING
                """,
                uid(f"subscription:{index}"),
                demo,
                {"deviceTypes": ["camera", "sensor"], "levels": ["critical", "major"]},
                {"type": target_type, "topic": topic, "url": url, "secret": None},
            )

        # ---------------- 脱敏策略 ----------------
        for index, (field, level, strategy) in enumerate(
            (
                ("contact", "L2", "MASK_MIDDLE"),
                ("ip", "L2", "MASK_LAST_SEGMENT"),
                ("install_location", "L1", "MASK_TAIL"),
                ("labels.token", "L3", "HASH"),
            ),
            start=1,
        ):
            await conn.execute(
                """
                INSERT INTO masking_policy (policy_id, tenant_id, field, level, strategy, roles)
                VALUES ($1,$2,$3,$4,$5,$6)
                ON CONFLICT (tenant_id, field) DO NOTHING
                """,
                uid(f"masking:{index}"),
                demo,
                field,
                level,
                strategy,
                [],
            )

        # ---------------- 导入任务 / 待治理 ----------------
        await conn.execute(
            """
            INSERT INTO import_task
                (task_id, tenant_id, status, total, accepted, rejected, failures)
            VALUES ($1,$2,'COMPLETED',5,4,1,$3)
            ON CONFLICT (task_id) DO NOTHING
            """,
            uid("import:1"),
            demo,
            [{"row": 5, "error": "deviceKey duplicated"}],
        )
        for index, source_path in enumerate(("$mode", "$alarm.code"), start=1):
            await conn.execute(
                """
                INSERT INTO pending_governance
                    (pending_id, tenant_id, mapping_id, device_id, kind, source_path, raw_value)
                VALUES ($1,$2,$3,$4,'enum_unknown',$5,$6)
                ON CONFLICT (pending_id) DO NOTHING
                """,
                uid(f"pending:{index}"),
                demo,
                uid("mapping:sensor"),
                uid("device:dev-th-0002"),
                source_path,
                "9" if source_path == "$mode" else "A999",
            )

    log("seeded relational data")


async def seed_audit(db: Postgres, settings: Settings) -> None:
    demo = uid("tenant:demo")
    pilot = uid("tenant:pilot")
    repo = AuditRepository(db, settings.audit_hmac_key)
    for tenant_id, entries in (
        (
            demo,
            [
                ("platform-admin", "tenant.create", "tenant/demo", True),
                ("platform-admin", "vendor.create", "vendor/acme", False),
                ("platform-admin", "model.publish", "model/camera.v1", False),
                ("platform-admin", "mapping.activate", "mapping/camera.mapping", False),
                ("platform-admin", "driver.upgrade", "driver/onvif-driver", True),
                ("platform-admin", "config.publish", "config/1.0.0", False),
                ("platform-admin", "device.delete", "device/dev-th-0004", True),
                ("platform-admin", "export.create", "export/seed", False),
            ],
        ),
        (
            pilot,
            [
                ("pilot-admin", "tenant.create", "tenant/pilot", True),
                ("pilot-admin", "device.create", "device/pilot-dev-0001", False),
            ],
        ),
    ):
        existing = await db.fetchval("SELECT count(*) FROM audit_log WHERE tenant_id=$1", tenant_id)
        if existing:
            continue
        for actor, action, target, critical in entries:
            await repo.append(
                tenant_id,
                actor=actor,
                action=action,
                target=target,
                result="SUCCESS",
                security_critical=critical,
                before=None,
                after={"seed": True},
            )
    log("seeded audit hash chains")


async def seed_clickhouse(settings: Settings) -> None:
    client = ClickHouseClient(settings)
    try:
        demo = uid("tenant:demo")
        existing: dict[str, int] = {}
        for table in ("event", "alarm", "event_dlq"):
            rows = await client.query(f"SELECT count() AS c FROM iov.{table}")
            existing[table] = int(rows[0]["c"]) if rows else 0
        base = datetime.combine(datetime.now(UTC).date(), dtime(0, 0), tzinfo=UTC)
        device_rows = [
            ("dev-cam-0001", "camera.v1", "1.0.0", "camera"),
            ("dev-th-0001", "sensor.th.v1", "1.0.0", "sensor"),
            ("dev-th-0002", "sensor.th.v1", "1.0.0", "sensor"),
            ("dev-radar-0001", "gateway.lte.v1", "1.0.0", "gateway"),
            ("dev-gw-0001", "gateway.lte.v1", "1.0.0", "gateway"),
        ]
        events: list[dict[str, Any]] = []
        for index in range(1, 41):
            device_key, model_id, mapping_version, category = device_rows[index % len(device_rows)]
            tenant_id = demo
            server_ts = base + timedelta(minutes=10 * index)
            payload = (
                {"temperature": round(20 + index * 0.3, 2), "humidity": 40 + index % 20}
                if category == "sensor"
                else {"video.online": index % 7 != 0, "video.bitrate": 2000 + index * 10}
            )
            events.append(
                {
                    "event_id": str(uid(f"event:{index}")),
                    "tenant_id": str(tenant_id),
                    "device_id": str(uid(f"device:{device_key}")),
                    "device_key": device_key,
                    "event_type": "telemetry",
                    "event_key": "telemetry.report",
                    "level": "info",
                    "device_ts": server_ts,
                    "server_ts": server_ts,
                    "model_id": model_id,
                    "model_version": "1.0.0",
                    "mapping_version": mapping_version,
                    "schema_version": "1.0.0",
                    "raw_code": "",
                    "payload": json.dumps(payload, ensure_ascii=False),
                    "raw_ref": f"s3://iov-raw/seed/{device_key}/{index}.json",
                    "replay_of": None,
                    "ingest_version": index,
                    "is_current": 1,
                }
            )
        if existing["event"] == 0:
            await client.insert("event", events, dedup_token="iov-seed-events-v1")

        alarms: list[dict[str, Any]] = []
        for index in range(1, 9):
            device_key = "dev-th-0001" if index % 2 else "dev-cam-0001"
            tenant_id, model_id = demo, ("sensor.th.v1" if index % 2 else "camera.v1")
            first_seen = base + timedelta(hours=1, minutes=index * 5)
            alarms.append(
                {
                    "alarm_id": str(uid(f"alarm:{index}")),
                    "tenant_id": str(tenant_id),
                    "device_id": str(uid(f"device:{device_key}")),
                    "code": "overheat" if index % 2 else "motion.detected",
                    "level": "critical" if index % 2 else "warning",
                    "state": "ACTIVE" if index % 3 else "ACKED",
                    "first_seen": first_seen,
                    "last_seen": first_seen + timedelta(minutes=3),
                    "count": 1 + index,
                    "cleared_at": None,
                    "dedupe_key": f"{tenant_id}:{device_key}:{index}",
                    "suppressed_by": "",
                    "suppressed_until": None,
                    "ingest_version": index,
                }
            )
        if existing["alarm"] == 0:
            await client.insert("alarm", alarms, dedup_token="iov-seed-alarms-v1")

        dlq = [
            {
                "dlq_id": str(uid("dlq:1")),
                "tenant_id": str(demo),
                "device_id": str(uid("device:dev-cam-0003")),
                "raw_ref": "s3://iov-raw/seed/bad-payload.json",
                "reason": "MAP_ENUM_UNKNOWN",
                "detail": "alarm.code=A999 未在字典中",
                "retry_count": 1,
                "ts": base + timedelta(hours=2),
            }
        ]
        if existing["event_dlq"] == 0:
            await client.insert("event_dlq", dlq, dedup_token="iov-seed-dlq-v1")
        if existing["event"] == 0:
            log(f"seeded ClickHouse events={len(events)} alarms={len(alarms)} dlq={len(dlq)}")
        else:
            log("ClickHouse seed data already present, skipped inserts")
    finally:
        await client.close()


async def summarize(db: Postgres, settings: Settings) -> None:
    tables = [
        "tenant",
        "vendor",
        "device_model",
        "site",
        "room",
        "asset",
        "device",
        "device_tag",
        "model_definition",
        "mapping",
        "mapping_dictionary",
        "driver",
        "driver_version",
        "cell",
        "command",
        "config_version",
        "subscription",
        "masking_policy",
        "pending_governance",
        "import_task",
        "audit_log",
    ]
    counts: dict[str, int] = {}
    for table in tables:
        counts[table] = int(await db.fetchval(f"SELECT count(*) FROM {table}"))
    client = ClickHouseClient(settings)
    try:
        for table in ("event", "alarm", "event_dlq"):
            rows = await client.query(f"SELECT count() AS c FROM iov.{table}")
            counts[f"ch.{table}"] = int(rows[0]["c"]) if rows else 0
    finally:
        await client.close()
    log("seed data scale: " + json.dumps(counts, ensure_ascii=False, sort_keys=True))


async def main() -> None:
    settings = Settings()
    settings.validate_for_runtime()
    log("waiting for dependencies")
    ensure_device_ca(settings)
    await ensure_postgres(settings.database_dsn)
    await ensure_clickhouse(settings)
    await ensure_kafka(settings.kafka_brokers)
    ensure_buckets(settings)
    await refresh_crl(settings)

    db = Postgres(settings)
    await db.connect()
    try:
        await seed_relational(db, settings)
        await seed_audit(db, settings)
        await seed_clickhouse(settings)
        await summarize(db, settings)
    finally:
        await db.close()

    demo = uid("tenant:demo")
    log(f"demo tenantId: {demo}")
    log("seed completed")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except Exception as exc:  # noqa: BLE001 - 初始化失败必须显式退出
        print(f"[seed] FAILED: {exc}", file=sys.stderr, flush=True)
        raise
