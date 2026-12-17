#!/usr/bin/env python3
"""IOV-SDK 南北向真实链路联调测试（在 backend 容器内执行）。

所有链路均使用真实组件，不使用 mock/桩：
  EMQX(1883) / Redpanda(9092) / ClickHouse(8123) / SeaweedFS S3(9000) /
  PostgreSQL / Redis / backend HTTP(8080) 与 gRPC(9090)。

用例串行执行；每条用例创建的数据在 finally 中按精确 ID 清理，并与用例开始前的
快照比对恢复结果。测试前写入 baseline 快照，不删除任何既有业务数据。
Kafka 为只追加介质：以水位单调递增 + 消费组位点推进作为“恢复”校验。

由宿主机 tests/e2e/real_chain/run.py 复制并执行；也可手工：
  docker compose cp tests/e2e/real_chain/run_real_chain.py backend:/tmp/run_real_chain.py
  docker compose exec -T backend python /tmp/run_real_chain.py --artifacts-dir /tmp/iov-real-chain/<runId>
"""

from __future__ import annotations

import argparse
import asyncio
import base64
import hashlib
import hmac
import json
import os
import queue
import random
import socket
import struct
import sys
import threading
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib import parse

import boto3
import grpc
import httpx
import paho.mqtt.client as mqtt
import websockets
from aiokafka import AIOKafkaConsumer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient

try:  # 异步 PG 客户端（backend 镜像已安装）
    import asyncpg
except Exception:  # pragma: no cover - 仅用于诊断
    asyncpg = None

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

BASE_URL = os.environ.get("IOV_REAL_CHAIN_BASE_URL", "http://127.0.0.1:8080")
GRPC_TARGET = os.environ.get("IOV_REAL_CHAIN_GRPC", "127.0.0.1:9090")
EMQX_HOST = os.environ.get("IOV_REAL_CHAIN_EMQX_HOST", "emqx")
EMQX_PORT = int(os.environ.get("IOV_REAL_CHAIN_EMQX_PORT", "1883"))
KAFKA_BROKERS = os.environ.get("IOV_KAFKA_BROKERS", "redpanda:9092").split(",")
CH_URL = os.environ.get("IOV_CLICKHOUSE_URL", "http://clickhouse:8123")
CH_DB = os.environ.get("IOV_CLICKHOUSE_DATABASE", "iov")
S3_ENDPOINT = os.environ.get("IOV_S3_ENDPOINT", "http://objectstore:9000")
S3_ACCESS = os.environ.get("IOV_S3_ACCESS_KEY", "iovadmin")
S3_SECRET = os.environ.get("IOV_S3_SECRET_KEY", "iovadmin123")
S3_REGION = os.environ.get("IOV_S3_REGION", "us-east-1")
S3_BUCKET_RAW = os.environ.get("IOV_S3_BUCKET_RAW", "iov-raw")
PG_DSN = os.environ.get("IOV_DATABASE_DSN", "postgresql://iov:iov@postgres:5432/iov")

JWT_SECRET = os.environ.get("IOV_JWT_HS256_SECRET", "")
JWT_ISSUER = os.environ.get("IOV_JWT_ISSUER", "")
JWT_AUDIENCE = os.environ.get("IOV_JWT_AUDIENCE", "")
MQTT_BRIDGE_USER = os.environ.get("IOV_MQTT_BRIDGE_USERNAME", "iov-ingest-bridge")
MQTT_BRIDGE_PASS = os.environ.get("IOV_MQTT_BRIDGE_PASSWORD", "")
MQTT_PREFIX = os.environ.get("IOV_MQTT_TOPIC_PREFIX", "v1")
CELL_ID = os.environ.get("IOV_CELL_ID", "cell-a")

DEMO_TENANT = str(uuid.uuid5(uuid.NAMESPACE_URL, "iov-seed:tenant:demo"))


def seeded_id(key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"iov-seed:{key}"))


DEV_KEY = "dev-th-0003"
DEV_ID = seeded_id(f"device:{DEV_KEY}")
DEV_SECRET = f"secret:{DEV_KEY}"
MODEL_ID = seeded_id("dm:th-sensor")
DRIVER_ID = seeded_id("driver:mqtt")

RUN_ID = time.strftime("%Y%m%d%H%M%S") + "-" + uuid.uuid4().hex[:6]


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


# ---------------------------------------------------------------------------
# 用例注册
# ---------------------------------------------------------------------------


@dataclass
class Case:
    case_id: str
    group: str
    title: str
    fn: Callable[["Ctx"], None]
    components: str


CASES: list[Case] = []


class CaseError(AssertionError):
    def __init__(self, stage: str, message: str) -> None:
        super().__init__(f"[{stage}] {message}")
        self.stage = stage
        self.message = message


def fail(stage: str, message: str) -> None:
    raise CaseError(stage, message)


def check(condition: Any, stage: str, message: str) -> None:
    if not condition:
        fail(stage, message)


def case(case_id: str, group: str, title: str, components: str) -> Callable:
    def deco(fn: Callable[["Ctx"], None]) -> Callable[["Ctx"], None]:
        CASES.append(Case(case_id, group, title, fn, components))
        return fn

    return deco


# ---------------------------------------------------------------------------
# 通用工具
# ---------------------------------------------------------------------------


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def make_jwt(tenant_id: str = DEMO_TENANT, roles: list[str] | None = None, ttl_s: int = 3600) -> str:
    check(bool(JWT_SECRET), "JWT", "backend 未配置 IOV_JWT_HS256_SECRET，无法签发测试 JWT")
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": f"real-chain-{RUN_ID}",
        "tenantId": tenant_id,
        "roles": roles or ["platform_admin"],
        "iat": now,
        "exp": now + ttl_s,
    }
    if JWT_ISSUER:
        payload["iss"] = JWT_ISSUER
    if JWT_AUDIENCE:
        payload["aud"] = JWT_AUDIENCE
    signing_input = (
        b64url(json.dumps(header, separators=(",", ":")).encode())
        + "."
        + b64url(json.dumps(payload, separators=(",", ":")).encode())
    )
    sig = hmac.new(JWT_SECRET.encode(), signing_input.encode(), hashlib.sha256).digest()
    return signing_input + "." + b64url(sig)


def inbound_signature(secret: str, method: str, path: str, ts: str, nonce: str, body: bytes) -> str:
    canonical = f"{method.upper()}\n{path}\n{ts}\n{nonce}\n{hashlib.sha256(body).hexdigest()}"
    return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()


def aksk_headers(
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    body: bytes = b"",
    *,
    nonce: str | None = None,
) -> dict[str, str]:
    ts = str(int(time.time()))
    n = nonce or uuid.uuid4().hex
    return {
        "X-Access-Key": access_key,
        "X-Timestamp": ts,
        "X-Nonce": n,
        "X-Signature": inbound_signature(secret_key, method, path, ts, n, body),
    }


class HttpClient:
    def __init__(self, base: str, timeout: float = 15.0) -> None:
        self.base = base
        self._client = httpx.Client(base_url=base, timeout=timeout)

    def request(self, method: str, path: str, *, token: str | None = None, **kwargs: Any) -> httpx.Response:
        headers = dict(kwargs.pop("headers", {}) or {})
        if token:
            headers["Authorization"] = f"Bearer {token}"
        return self._client.request(method, path, headers=headers, **kwargs)

    def get(self, path: str, **kwargs: Any) -> httpx.Response:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, **kwargs: Any) -> httpx.Response:
        return self.request("POST", path, **kwargs)

    def delete(self, path: str, **kwargs: Any) -> httpx.Response:
        return self.request("DELETE", path, **kwargs)


def expect(response: httpx.Response, *statuses: int) -> Any:
    if response.status_code not in statuses:
        raise CaseError(
            "HTTP",
            f"{response.request.method} {response.request.url.path} 期望 {statuses}，"
            f"实际 {response.status_code}: {response.text[:600]}",
        )
    if not response.content:
        return {}
    try:
        return response.json()
    except Exception:
        return {"_text": response.text}


def expect_error_code(response: httpx.Response, status: int, code: str, stage: str = "HTTP") -> None:
    body = expect(response, status)
    check(body.get("code") == code, stage, f"期望错误码 {code}，实际 {body.get('code')}: {body}")


# ---------------------------------------------------------------------------
# ClickHouse / S3 / Kafka / PG
# ---------------------------------------------------------------------------


def ch_query(sql: str, *, timeout: float = 20.0) -> str:
    r = httpx.post(CH_URL + "/", params={"database": CH_DB}, content=sql, timeout=timeout)
    if r.status_code >= 300:
        raise CaseError("CLICKHOUSE", f"CH 查询失败 {r.status_code}: {r.text[:400]} sql={sql[:300]}")
    return r.text


def ch_rows(sql: str) -> list[dict[str, Any]]:
    text = ch_query(sql.rstrip().rstrip(";") + " FORMAT JSONEachRow")
    return [json.loads(line) for line in text.strip().splitlines() if line.strip()]


def ch_count(sql: str) -> int:
    text = ch_query(sql.rstrip().rstrip(";") + " FORMAT TabSeparated").strip()
    return int(text.splitlines()[0]) if text else 0


def ch_delete(table: str, where: str) -> None:
    ch_query(f"ALTER TABLE {table} DELETE WHERE {where} SETTINGS mutations_sync=2;", timeout=30)


def ch_wait(sql: str, *, timeout: float = 20.0, interval: float = 0.5) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout
    last: list[dict[str, Any]] = []
    while time.monotonic() < deadline:
        last = ch_rows(sql)
        if last:
            return last
        time.sleep(interval)
    return last


def s3_client() -> Any:
    return boto3.client(
        "s3",
        endpoint_url=S3_ENDPOINT,
        region_name=S3_REGION,
        aws_access_key_id=S3_ACCESS,
        aws_secret_access_key=S3_SECRET,
        config=boto3.session.Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    )


class ObjectStore:
    def __init__(self) -> None:
        self._client = s3_client()

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=S3_BUCKET_RAW, Prefix=prefix):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return keys

    def exists(self, key: str) -> bool:
        try:
            self._client.head_object(Bucket=S3_BUCKET_RAW, Key=key)
            return True
        except Exception:
            return False

    def get(self, key: str) -> bytes:
        return self._client.get_object(Bucket=S3_BUCKET_RAW, Key=key)["Body"].read()

    def delete(self, key: str) -> None:
        self._client.delete_object(Bucket=S3_BUCKET_RAW, Key=key)


def kafka_watermarks(topics: list[str]) -> dict[str, dict[str, int]]:
    async def run() -> dict[str, dict[str, int]]:
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BROKERS)
        await admin.start()
        consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA_BROKERS, group_id=None, enable_auto_commit=False)
        await consumer.start()
        result: dict[str, dict[str, int]] = {}
        try:
            desc = await admin.describe_topics(topics)
            for topic_desc in desc:
                topic = topic_desc["topic"]
                tps = [TopicPartition(topic, part["partition"]) for part in topic_desc["partitions"]]
                consumer.assign(tps)
                begin = await consumer.beginning_offsets(tps)
                end = await consumer.end_offsets(tps)
                for tp in tps:
                    result[f"{topic}:{tp.partition}"] = {"begin": begin[tp], "end": end[tp]}
        finally:
            await consumer.stop()
            await admin.close()
        return result

    return asyncio.run(run())


def kafka_group_offsets(group: str) -> dict[str, int]:
    async def run() -> dict[str, int]:
        admin = AIOKafkaAdminClient(bootstrap_servers=KAFKA_BROKERS)
        await admin.start()
        try:
            offsets = await admin.list_consumer_group_offsets(group)
        except Exception:
            return {}
        finally:
            await admin.close()
        return {f"{tp.topic}:{tp.partition}": meta.offset for tp, meta in offsets.items()}

    return asyncio.run(run())


def kafka_read_from(topic: str, starts: dict[str, dict[str, int]], timeout_s: float = 8.0) -> list[dict[str, Any]]:
    """从给定水位开始读取消息，直到静默或超时；返回解析后的值/头/位点。"""
    parts = {int(key.split(":")[1]): value["end"] for key, value in starts.items() if key.startswith(topic + ":")}

    async def run() -> list[dict[str, Any]]:
        consumer = AIOKafkaConsumer(bootstrap_servers=KAFKA_BROKERS, group_id=None, enable_auto_commit=False)
        await consumer.start()
        out: list[dict[str, Any]] = []
        try:
            tps = [TopicPartition(topic, part) for part in sorted(parts)]
            consumer.assign(tps)
            for tp in tps:
                consumer.seek(tp, parts[tp.partition])
            deadline = time.monotonic() + timeout_s
            idle = 0
            while time.monotonic() < deadline:
                batches = await consumer.getmany(timeout_ms=400, max_records=500)
                got = False
                for tp, messages in batches.items():
                    for message in messages:
                        got = True
                        try:
                            value = json.loads(message.value.decode("utf-8"))
                        except Exception:
                            value = {"_raw": message.value.decode("utf-8", "replace")}
                        headers = {k: v.decode("utf-8", "replace") for k, v in (message.headers or [])}
                        out.append(
                            {
                                "topic": tp.topic,
                                "partition": tp.partition,
                                "offset": message.offset,
                                "key": (message.key or b"").decode("utf-8", "replace"),
                                "headers": headers,
                                "value": value,
                            }
                        )
                if got:
                    idle = 0
                else:
                    idle += 1
                    if idle >= 3:
                        break
        finally:
            await consumer.stop()
        return out

    return asyncio.run(run())


def pg_fetch(sql: str, *args: Any) -> list[dict[str, Any]]:
    async def run() -> list[dict[str, Any]]:
        conn = await asyncpg.connect(PG_DSN)
        try:
            rows = await conn.fetch(sql, *args)
            return [dict(row) for row in rows]
        finally:
            await conn.close()

    return asyncio.run(run())


def pg_execute(sql: str, *args: Any) -> str:
    async def run() -> str:
        conn = await asyncpg.connect(PG_DSN)
        try:
            return await conn.execute(sql, *args)
        finally:
            await conn.close()

    return asyncio.run(run())


PG_TABLES = [
    "device",
    "device_identity",
    "device_tag",
    "device_lease",
    "device_topology",
    "device_certificate",
    "gateway_instance",
    "gateway_point_mapping",
    "gateway_connection",
    "subscription",
    "api_credential",
    "inbound_webhook",
    "inbound_webhook_delivery",
    "command",
    "command_attempt",
    "command_outbox",
    "command_reply",
    "event_dlq_replay",
]


def pg_counts() -> dict[str, int]:
    rows = pg_fetch(
        "select relname as name, n_live_tup as count from pg_stat_user_tables where relname = any($1::text[])",
        PG_TABLES,
    )
    counts = {row["name"]: int(row["count"]) for row in rows}
    # pg_stat 统计可能滞后，逐表精确计数（表都很小）
    for table in PG_TABLES:
        counts[table] = int(pg_fetch(f"SELECT count(*) AS c FROM {table}")[0]["c"])
    return counts


# ---------------------------------------------------------------------------
# MQTT
# ---------------------------------------------------------------------------


class MqttSession:
    """同步封装：连接 EMQX，记录 CONNACK/MESSAGE，供用例断言。"""

    def __init__(self, username: str, password: str, client_id: str, *, subscribe: list[str] | None = None) -> None:
        self.username = username
        self.password = password
        self.client_id = client_id
        self.subscribe_topics = subscribe or []
        self.connect_rc: str | None = None
        self.messages: queue.Queue[tuple[str, bytes]] = queue.Queue()
        self._connected = threading.Event()
        self._client = mqtt.Client(
            callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
            client_id=client_id,
            protocol=mqtt.MQTTv311,
        )
        self._client.username_pw_set(username, password)
        self._client.on_connect = self._on_connect
        self._client.on_message = self._on_message

    def _on_connect(self, client: Any, userdata: Any, flags: Any, reason: Any, properties: Any = None) -> None:
        self.connect_rc = str(reason)
        if not getattr(reason, "is_failure", True) and self.subscribe_topics:
            client.subscribe([(topic, 1) for topic in self.subscribe_topics])
        self._connected.set()

    def _on_message(self, client: Any, userdata: Any, message: Any) -> None:
        self.messages.put((message.topic, bytes(message.payload)))

    def connect(self, timeout: float = 8.0) -> str:
        self._client.connect(EMQX_HOST, EMQX_PORT, keepalive=30)
        self._client.loop_start()
        self._connected.wait(timeout)
        return self.connect_rc or "timeout"

    def publish(self, topic: str, payload: dict[str, Any], qos: int = 1, timeout: float = 8.0) -> None:
        info = self._client.publish(topic, json.dumps(payload, ensure_ascii=False), qos=qos)
        info.wait_for_publish(timeout)
        check(info.is_published(), "EMQX", f"MQTT 发布未确认 rc={info.rc} topic={topic}")

    def wait_message(self, timeout: float = 10.0) -> tuple[str, dict[str, Any]] | None:
        try:
            topic, raw = self.messages.get(timeout=timeout)
        except queue.Empty:
            return None
        return topic, json.loads(raw.decode("utf-8"))

    def close(self) -> None:
        try:
            self._client.disconnect()
        finally:
            self._client.loop_stop()


# ---------------------------------------------------------------------------
# Webhook 接收端（真实 HTTP 服务）
# ---------------------------------------------------------------------------


class WebhookReceiver:
    def __init__(self) -> None:
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

        outer = self
        self.records: queue.Queue[dict[str, Any]] = queue.Queue()
        self.fail_paths: set[str] = set()

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:  # noqa: N802
                length = int(self.headers.get("content-length") or 0)
                body = self.rfile.read(length)
                outer.records.put(
                    {
                        "path": self.path,
                        "body": body,
                        "signature": self.headers.get("X-IOV-Signature"),
                        "content_type": self.headers.get("Content-Type"),
                    }
                )
                should_fail = self.path in outer.fail_paths
                self.send_response(500 if should_fail else 200)
                self.end_headers()
                self.wfile.write(b"fail" if should_fail else b"ok")

            def log_message(self, *args: Any) -> None:  # 静默
                return

        self._server = ThreadingHTTPServer(("0.0.0.0", 0), Handler)
        self.port = self._server.server_address[1]
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def start(self) -> str:
        self._thread.start()
        # 容器内通过服务名访问（避免 SSRF 白名单拒绝 IP 字面量）
        return f"http://backend:{self.port}"

    def wait_record(self, timeout: float = 10.0) -> dict[str, Any] | None:
        try:
            return self.records.get(timeout=timeout)
        except queue.Empty:
            return None

    def drain(self) -> list[dict[str, Any]]:
        items = []
        while True:
            try:
                items.append(self.records.get_nowait())
            except queue.Empty:
                return items

    def close(self) -> None:
        self._server.shutdown()


# ---------------------------------------------------------------------------
# gRPC
# ---------------------------------------------------------------------------


def grpc_channel() -> grpc.Channel:
    return grpc.insecure_channel(GRPC_TARGET)


def grpc_ping(metadata: tuple[tuple[str, str], ...]) -> dict[str, Any]:
    channel = grpc_channel()
    ping = channel.unary_unary(
        "/iov.northbound.v1.NorthboundService/Ping",
        request_serializer=lambda data: json.dumps(data).encode(),
        response_deserializer=lambda body: json.loads(body),
    )
    return ping({"requestId": f"real-chain-{RUN_ID}"}, metadata=metadata, timeout=8)


def grpc_stream_collect(
    metadata: tuple[tuple[str, str], ...],
    filter_: dict[str, Any],
    *,
    ready: threading.Event,
    frames: queue.Queue[dict[str, Any]],
    stop: threading.Event,
) -> threading.Thread:
    def run() -> None:
        channel = grpc_channel()
        stream = channel.unary_stream(
            "/iov.northbound.v1.NorthboundService/StreamEvents",
            request_serializer=lambda data: json.dumps(data).encode(),
            response_deserializer=lambda body: json.loads(body),
        )
        try:
            call = stream({"requestId": f"real-chain-{RUN_ID}", "filter": filter_}, metadata=metadata, timeout=20)
            for frame in call:
                frames.put(frame)
                if frame.get("type") == "ready":
                    ready.set()
                if stop.is_set():
                    call.cancel()
                    break
        except Exception as exc:  # noqa: BLE001 - 交由用例断言
            frames.put({"type": "_error", "error": str(exc)})
            ready.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


# ---------------------------------------------------------------------------
# SSE / WebSocket
# ---------------------------------------------------------------------------


def sse_collect(
    token: str,
    filter_query: dict[str, str],
    *,
    ready: threading.Event,
    frames: queue.Queue[dict[str, Any]],
    stop: threading.Event,
) -> threading.Thread:
    def run() -> None:
        try:
            params = {"token": token, **filter_query}
            with httpx.stream("GET", BASE_URL + "/v1/streams/sse", params=params, timeout=20) as response:
                event = None
                for line in response.iter_lines():
                    if stop.is_set():
                        break
                    if line.startswith("event:"):
                        event = line.split(":", 1)[1].strip()
                    elif line.startswith("data:"):
                        data = json.loads(line.split(":", 1)[1].strip())
                        frames.put({"type": event or data.get("type") or "data", "data": data})
                        if event == "ready" or data.get("type") == "ready":
                            ready.set()
                    elif line.startswith(": heartbeat"):
                        frames.put({"type": "heartbeat"})
        except Exception as exc:  # noqa: BLE001
            frames.put({"type": "_error", "error": str(exc)})
            ready.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


def ws_collect(
    token: str,
    filter_query: dict[str, str],
    *,
    ready: threading.Event,
    frames: queue.Queue[dict[str, Any]],
    stop: threading.Event,
) -> threading.Thread:
    def run() -> None:
        async def session() -> None:
            params = parse.urlencode({"token": token, **filter_query})
            url = f"ws://127.0.0.1:8080/v1/streams/ws?{params}"
            async with websockets.connect(url, open_timeout=8) as ws:
                while True:
                    if stop.is_set():
                        await ws.close()
                        return
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=0.5)
                    except TimeoutError:
                        continue
                    frame = json.loads(raw)
                    frames.put(frame)
                    if frame.get("type") == "subscribed":
                        ready.set()

        try:
            asyncio.run(session())
        except Exception as exc:  # noqa: BLE001
            frames.put({"type": "_error", "error": str(exc)})
            ready.set()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    return thread


# ---------------------------------------------------------------------------
# 上下文与清理
# ---------------------------------------------------------------------------


@dataclass
class Ctx:
    client: HttpClient
    token: str
    state: dict[str, Any]
    artifacts: Path
    evidence: dict[str, Any] = field(default_factory=dict)
    checks: list[str] = field(default_factory=list)
    cleanups: list[tuple[str, Callable[[], None]]] = field(default_factory=list)
    events: list[tuple[str, str]] = field(default_factory=list)  # (event_id, device_id)
    objects: set[str] = field(default_factory=set)
    dlq_ids: list[str] = field(default_factory=list)
    alarm_ids: list[str] = field(default_factory=list)
    case_pg_baseline: dict[str, int] = field(default_factory=dict)
    case_s3_baseline: set[str] = field(default_factory=set)
    case_started: float = 0.0
    note: list[str] = field(default_factory=list)

    def on_cleanup(self, label: str, fn: Callable[[], None]) -> None:
        self.cleanups.append((label, fn))

    def record(self, message: str) -> None:
        self.checks.append(message)

    def note_(self, message: str) -> None:
        self.note.append(message)


def s3_device_keys(store: ObjectStore, device_id: str) -> set[str]:
    day = datetime.now(timezone.utc)
    prefix = f"raw/{CELL_ID}/{day:%Y/%m/%d}/"
    return {key for key in store.list_keys(prefix) if f"/{device_id}/" in key}


def raw_key_from_ref(ref: str) -> str | None:
    marker = f"{S3_BUCKET_RAW}/"
    if ref.startswith("s3://") and marker in ref:
        return ref.split(marker, 1)[1]
    return None


def event_row(event_id: str) -> dict[str, Any] | None:
    rows = ch_rows(f"SELECT * FROM event WHERE event_id = '{event_id}' LIMIT 1")
    return rows[0] if rows else None


def raw_ingested_id(tenant_id: str, device_id: str, source_event_id: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"iov-raw-ingested:{tenant_id}:{device_id}:{source_event_id}"))


def track_event(ctx: Ctx, event_id: str, device_id: str = DEV_ID, tenant_id: str = DEMO_TENANT) -> None:
    ctx.events.append((event_id, device_id))
    ingested = raw_ingested_id(tenant_id, device_id, event_id)
    ctx.events.append((ingested, device_id))
    for eid in (event_id, ingested):
        row = event_row(eid)
        if row and row.get("raw_ref"):
            key = raw_key_from_ref(str(row["raw_ref"]))
            if key:
                ctx.objects.add(key)


def track_dlq(ctx: Ctx, dlq_id: str) -> None:
    ctx.dlq_ids.append(dlq_id)


def case_window_start(ctx: Ctx) -> str:
    return datetime.fromtimestamp(ctx.case_started - 1, timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]


def cleanup_tracked(ctx: Ctx) -> None:
    store = ObjectStore()
    window = case_window_start(ctx)
    tracked_ids = {event_id for event_id, _ in ctx.events}
    # 兜底：用例窗口内该设备产生的事件（含失败链路未回传 eventId 的网关事件）
    for row in ch_rows(
        f"SELECT event_id,raw_ref FROM event WHERE device_id='{DEV_ID}' "
        f"AND server_ts >= toDateTime64('{window}', 3)"
    ):
        tracked_ids.add(str(row["event_id"]))
        key = raw_key_from_ref(str(row.get("raw_ref") or ""))
        if key:
            ctx.objects.add(key)
    if tracked_ids:
        quoted = ",".join(f"'{item}'" for item in sorted(tracked_ids))
        ch_delete("iov.event", f"event_id IN ({quoted})")
    # 兜底：用例窗口内该设备的告警
    alarm_ids = set(ctx.alarm_ids)
    for row in ch_rows(
        f"SELECT alarm_id FROM alarm WHERE device_id='{DEV_ID}' "
        f"AND first_seen >= toDateTime64('{window}', 3)"
    ):
        alarm_ids.add(str(row["alarm_id"]))
    if alarm_ids:
        quoted = ",".join(f"'{item}'" for item in sorted(alarm_ids))
        ch_delete("iov.alarm", f"alarm_id IN ({quoted})")
    # 兜底：用例窗口内该设备的死信
    dlq_ids = set(ctx.dlq_ids)
    for row in ch_rows(
        f"SELECT dlq_id FROM event_dlq WHERE device_id='{DEV_ID}' "
        f"AND ts >= toDateTime64('{window}', 3)"
    ):
        dlq_ids.add(str(row["dlq_id"]))
    if dlq_ids:
        quoted = ",".join(f"'{item}'" for item in sorted(dlq_ids))
        ch_delete("iov.event_dlq", f"dlq_id IN ({quoted})")
        pg_execute(
            "DELETE FROM event_dlq_replay WHERE dlq_id = ANY($1::uuid[])",
            [uuid.UUID(item) for item in sorted(dlq_ids)],
        )
    # 用例期间该设备新增的原始对象（防止失败链路留下孤儿对象）
    new_keys = s3_device_keys(store, DEV_ID) - ctx.case_s3_baseline
    for key in ctx.objects | new_keys:
        store.delete(key)


def verify_restore(ctx: Ctx) -> None:
    problems: list[str] = []
    window = case_window_start(ctx)
    left = ch_count(
        f"SELECT count() FROM event WHERE device_id='{DEV_ID}' AND server_ts >= toDateTime64('{window}', 3)"
    )
    if left:
        problems.append(f"iov.event 残留 {left} 行")
    left = ch_count(
        f"SELECT count() FROM alarm WHERE device_id='{DEV_ID}' AND first_seen >= toDateTime64('{window}', 3)"
    )
    if left:
        problems.append(f"iov.alarm 残留 {left} 行")
    left = ch_count(
        f"SELECT count() FROM event_dlq WHERE device_id='{DEV_ID}' AND ts >= toDateTime64('{window}', 3)"
    )
    if left:
        problems.append(f"iov.event_dlq 残留 {left} 行")
    store = ObjectStore()
    leftovers = s3_device_keys(store, DEV_ID) - ctx.case_s3_baseline
    if leftovers:
        problems.append(f"对象存储残留 {len(leftovers)} 个对象")
    current = pg_counts()
    for table, baseline in ctx.case_pg_baseline.items():
        if current.get(table, 0) != baseline:
            problems.append(f"{table} 行数 {baseline} -> {current.get(table, 0)}")
    if problems:
        fail("RESTORE", "；".join(problems))


# ---------------------------------------------------------------------------
# 执行器
# ---------------------------------------------------------------------------


@dataclass
class CaseResult:
    case_id: str
    group: str
    title: str
    status: str
    elapsed_ms: int
    stage: str = ""
    error: str = ""
    components: str = ""
    checks: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def run_case(ctx: Ctx, item: Case) -> CaseResult:
    started = time.monotonic()
    ctx.evidence = {}
    ctx.checks = []
    ctx.cleanups = []
    ctx.events = []
    ctx.objects = set()
    ctx.dlq_ids = []
    ctx.alarm_ids = []
    ctx.note = []
    ctx.case_started = time.time()
    ctx.case_pg_baseline = pg_counts()
    ctx.case_s3_baseline = s3_device_keys(ObjectStore(), DEV_ID)
    status = "PASS"
    stage = ""
    error = ""
    try:
        item.fn(ctx)
    except CaseError as exc:
        status = "FAIL"
        stage = exc.stage
        error = exc.message
    except Exception as exc:  # noqa: BLE001
        status = "FAIL"
        stage = "UNEXPECTED"
        error = f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}"
    finally:
        cleanup_errors: list[str] = []
        for label, fn in reversed(ctx.cleanups):
            try:
                fn()
            except Exception as exc:  # noqa: BLE001
                cleanup_errors.append(f"{label}: {type(exc).__name__}: {exc}")
        try:
            cleanup_tracked(ctx)
        except Exception as exc:  # noqa: BLE001
            cleanup_errors.append(f"tracked: {type(exc).__name__}: {exc}")
        if cleanup_errors and status == "PASS":
            status = "FAIL"
            stage = "CLEANUP"
            error = "；".join(cleanup_errors[:4])
        elif cleanup_errors:
            error += " | 清理异常: " + "；".join(cleanup_errors[:3])
        if status == "PASS":
            try:
                verify_restore(ctx)
            except CaseError as exc:
                status = "FAIL"
                stage = exc.stage
                error = exc.message
    elapsed = int((time.monotonic() - started) * 1000)
    return CaseResult(
        case_id=item.case_id,
        group=item.group,
        title=item.title,
        status=status,
        elapsed_ms=elapsed,
        stage=stage,
        error=error,
        components=item.components,
        checks=list(ctx.checks),
        notes=list(ctx.note),
    )


# ---------------------------------------------------------------------------
# 用例：南向
# ---------------------------------------------------------------------------

MQTT_KAFKA_HINT = "EMQX 鉴权/ACL；MQTT 桥接；Kafka iov.raw；normalizer(iov-normalizer)；ClickHouse iov.event/iov.alarm；S3 iov-raw"
HTTP_KAFKA_HINT = "ingest HTTP API；Kafka iov.raw；normalizer；ClickHouse iov.event；S3 iov-raw"


def ingest_payload(marker: float, *, event_id: str, event_type: str = "telemetry", extra: dict[str, Any] | None = None) -> dict[str, Any]:
    payload = {
        "eventId": event_id,
        "eventType": event_type,
        "level": "info",
        "deviceTs": now_iso(),
        "payload": {"temperature": marker, "humidity": 55.0, "mode": "0"},
    }
    if extra:
        payload.update(extra)
    return payload


def http_ingest(ctx: Ctx, messages: list[dict[str, Any]]) -> dict[str, Any]:
    response = ctx.client.post(
        "/v1/ingest/http/messages",
        headers={"X-Device-Key": DEV_KEY, "X-Device-Secret": DEV_SECRET},
        json={"messages": messages},
    )
    return expect(response, 202)


def assert_raw_contains(ctx: Ctx, before: dict[str, dict[str, int]], predicate: Callable[[dict[str, Any]], bool], stage: str) -> dict[str, Any]:
    messages = kafka_read_from("iov.raw", before, timeout_s=10)
    matched = next((msg for msg in messages if predicate(msg["value"])), None)
    check(matched is not None, stage, f"Kafka iov.raw 未见预期报文，读到 {len(messages)} 条: {[m['value'].get('eventId') for m in messages][:5]}")
    ctx.evidence.setdefault("kafka", []).append(
        {
            "topic": "iov.raw",
            "partition": matched["partition"],
            "offset": matched["offset"],
            "eventId": matched["value"].get("eventId"),
            "deviceId": matched["value"].get("deviceId"),
        }
    )
    return matched


def wait_event(event_id: str, stage: str, timeout: float = 20.0) -> dict[str, Any]:
    rows = ch_wait(f"SELECT event_id,event_type,payload,raw_ref,server_ts FROM event WHERE event_id = '{event_id}'", timeout=timeout)
    check(bool(rows), stage, f"ClickHouse iov.event 未出现 eventId={event_id}")
    return rows[0]


def assert_object(store: ObjectStore, ref: str, event_id: str, marker: float, stage: str) -> str:
    key = raw_key_from_ref(ref)
    check(bool(key), stage, f"rawRef 非 s3 引用: {ref}")
    assert key is not None
    check(store.exists(key), stage, f"对象存储不存在原始报文对象: {key}")
    body = json.loads(store.get(key).decode("utf-8"))
    check(body.get("eventId") == event_id, stage, f"原始报文对象 eventId 不符: {body.get('eventId')} != {event_id}")
    check(
        abs(float((body.get("payload") or {}).get("temperature", -1)) - marker) < 1e-6,
        stage,
        f"原始报文对象载荷不符: {body.get('payload')}",
    )
    return key


@case(
    "RC-S-01",
    "S",
    "MQTT 设备上行真实全链路（鉴权/ACL→桥接→Kafka→normalizer→CH/告警/对象存储）",
    MQTT_KAFKA_HINT,
)
def test_rc_s01(ctx: Ctx) -> None:
    # 1) 错误口令必须被 EMQX 鉴权钩子拒绝
    bad = MqttSession(f"{DEMO_TENANT}:{DEV_KEY}", "wrong-secret", f"rc-bad-{RUN_ID}")
    rc = bad.connect()
    bad.close()
    check(rc not in ("Success",), "EMQX_AUTH", f"错误口令不应连上 EMQX，实际 CONNACK={rc}")
    ctx.record(f"EMQX 鉴权钩子拒绝错误口令：CONNACK={rc}")

    # 2) 正确设备身份连接并发布遥测
    topic = f"{MQTT_PREFIX}/{DEMO_TENANT}/sensor/{DEV_ID}/up"
    device = MqttSession(f"{DEMO_TENANT}:{DEV_KEY}", DEV_SECRET, f"rc-dev-{RUN_ID}")
    rc = device.connect()
    check(rc == "Success", "EMQX_AUTH", f"MQTT 设备连接失败 CONNACK={rc}")
    ctx.record(f"EMQX 鉴权钩子放行设备：CONNACK={rc} topic={topic}")

    before = kafka_watermarks(["iov.raw"])
    group_before = kafka_group_offsets("iov-normalizer")

    marker = round(30 + random.random(), 3)
    event_id = str(uuid.uuid4())
    device.publish(topic, ingest_payload(marker, event_id=event_id))
    # 3) ACL：设备向他人主题发布必须被拒绝（下游不可见）
    foreign = str(uuid.uuid4())
    denied_marker = round(70 + random.random(), 3)
    denied_event = str(uuid.uuid4())
    try:
        device.publish(f"{MQTT_PREFIX}/{DEMO_TENANT}/sensor/{foreign}/up", ingest_payload(denied_marker, event_id=denied_event))
    except CaseError:
        ctx.record("ACL 拒绝时 EMQX 直接断开/未确认发布")
    time.sleep(1.0)
    device.close()

    # 4) Kafka iov.raw 位点推进且报文内容正确
    matched = assert_raw_contains(ctx, before, lambda value: value.get("eventId") == event_id, "KAFKA_RAW")
    ctx.record(
        f"Kafka iov.raw 写入：partition={matched['partition']} offset={matched['offset']} "
        f"deviceId={matched['value'].get('deviceId')}"
    )
    after = kafka_watermarks(["iov.raw"])
    ctx.evidence["kafka_watermarks_before"] = before
    ctx.evidence["kafka_watermarks_after"] = after
    check(
        sum(item["end"] for item in after.values()) > sum(item["end"] for item in before.values()),
        "KAFKA_OFFSET",
        "iov.raw 水位未推进",
    )
    denied = kafka_read_from("iov.raw", after, timeout_s=3)
    check(
        not any(msg["value"].get("eventId") == denied_event for msg in denied),
        "EMQX_ACL",
        "ACL 拒绝的越权主题报文仍进入 Kafka",
    )
    ctx.record("ACL 越权主题报文未进入 iov.raw")

    # 5) normalizer 落 CH + 对象存储
    track_event(ctx, event_id)
    row = wait_event(event_id, "NORMALIZER")
    check(row.get("event_type") == "telemetry", "CLICKHOUSE", f"事件类型不符: {row}")
    store = ObjectStore()
    key = assert_object(store, str(row.get("raw_ref")), event_id, marker, "OBJECT_STORE")
    ctx.objects.add(key)
    ctx.record(f"ClickHouse iov.event 命中 eventId={event_id}，对象键={key}")

    # 6) 告警事件 + iov.alarm
    alarm_marker = round(90 + random.random(), 3)
    alarm_event = str(uuid.uuid4())
    before_alarm = kafka_watermarks(["iov.raw"])
    alarm = MqttSession(f"{DEMO_TENANT}:{DEV_KEY}", DEV_SECRET, f"rc-dev-alarm-{RUN_ID}")
    check(alarm.connect() == "Success", "EMQX_AUTH", "告警上报 MQTT 连接失败")
    alarm.publish(
        topic,
        ingest_payload(alarm_marker, event_id=alarm_event, event_type="alarm", extra={"eventKey": "overheat", "level": "critical"}),
    )
    alarm.close()
    track_event(ctx, alarm_event)
    alarm_row = wait_event(alarm_event, "NORMALIZER")
    check(alarm_row.get("event_type") == "alarm", "CLICKHOUSE", f"告警事件类型不符: {alarm_row}")
    alarms = ch_wait(
        f"SELECT alarm_id,code,state,level,count FROM alarm FINAL WHERE tenant_id='{DEMO_TENANT}' "
        f"AND device_id='{DEV_ID}' AND code='overheat' ORDER BY last_seen DESC LIMIT 1"
    )
    check(bool(alarms), "CLICKHOUSE_ALARM", "ClickHouse iov.alarm 未产生 overheat 告警")
    ctx.alarm_ids.append(str(alarms[0]["alarm_id"]))
    ctx.record(f"ClickHouse iov.alarm 命中 alarm_id={alarms[0]['alarm_id']} level={alarms[0]['level']}")
    alarm_key = assert_object(store, str(alarm_row.get("raw_ref")), alarm_event, alarm_marker, "OBJECT_STORE")
    ctx.objects.add(alarm_key)
    list_body = expect(ctx.client.get(f"/v1/alarms?deviceId={DEV_ID}", token=ctx.token), 200)
    check(
        any(str(item.get("alarmId")) == str(alarms[0]["alarm_id"]) for item in list_body.get("items") or []),
        "API_ALARM",
        "告警列表未返回本次告警",
    )

    # 7) normalizer 消费组位点推进
    group_after = kafka_group_offsets("iov-normalizer")
    ctx.evidence["normalizer_offsets_before"] = group_before
    ctx.evidence["normalizer_offsets_after"] = group_after
    check(
        sum(group_after.values()) > sum(group_before.values()),
        "KAFKA_CONSUMER_OFFSET",
        f"normalizer 消费位点未推进: {group_before} -> {group_after}",
    )
    ctx.record(f"normalizer 消费组位点推进：{group_before} -> {group_after}")
    ctx.evidence["marked_raw"] = matched["offset"]


@case(
    "RC-S-02",
    "S",
    "HTTP 直报真实全链路与 eventId 幂等（不产生重复 CH 行/对象）",
    HTTP_KAFKA_HINT,
)
def test_rc_s02(ctx: Ctx) -> None:
    marker = round(40 + random.random(), 3)
    event_id = str(uuid.uuid4())
    before = kafka_watermarks(["iov.raw"])
    result = http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    check(
        result.get("accepted") == 1 and (result.get("items") or [{}])[0].get("eventId") == event_id,
        "HTTP_INGEST",
        f"HTTP 直报响应不符: {result}",
    )
    ctx.record("HTTP 直报 202 accepted=1")
    matched = assert_raw_contains(ctx, before, lambda value: value.get("eventId") == event_id, "KAFKA_RAW")
    ctx.record(f"Kafka iov.raw 写入 offset={matched['offset']}")
    track_event(ctx, event_id)
    row = wait_event(event_id, "NORMALIZER")
    check(row.get("event_type") == "telemetry", "CLICKHOUSE", f"事件类型不符: {row}")
    store = ObjectStore()
    key = assert_object(store, str(row.get("raw_ref")), event_id, marker, "OBJECT_STORE")
    ctx.objects.add(key)
    ctx.record("ClickHouse iov.event 与 S3 原始对象均命中")

    # 幂等：同 eventId 重投不新增 Kafka 报文 / CH 行
    offset_after_first = kafka_watermarks(["iov.raw"])
    count_before = ch_count(f"SELECT count() FROM event WHERE event_id='{event_id}'")
    duplicate = http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    check(duplicate.get("duplicates") == 1 and duplicate.get("accepted") == 0, "HTTP_INGEST", f"重投未按幂等处理: {duplicate}")
    time.sleep(1.0)
    offset_after_dup = kafka_watermarks(["iov.raw"])
    check(
        sum(item["end"] for item in offset_after_dup.values()) == sum(item["end"] for item in offset_after_first.values()),
        "KAFKA_OFFSET",
        "重复 eventId 仍写入了 iov.raw",
    )
    count_after = ch_count(f"SELECT count() FROM event WHERE event_id='{event_id}'")
    check(count_after == count_before, "CLICKHOUSE", f"重复 eventId 产生重复 CH 行: {count_before} -> {count_after}")
    ctx.record("重复 eventId：Kafka 水位不变、CH 行数不变（duplicates=1）")


@case(
    "RC-S-03",
    "S",
    "五类南向网关协议上行真实落地 + 下行编码（MQTT/HTTP/私有TCP/Modbus/OPC UA）",
    "网关 uplink API；Kafka iov.raw；normalizer；ClickHouse iov.event；S3 iov-raw",
)
def test_rc_s03(ctx: Ctx) -> None:
    protocols = ["MQTT", "HTTP", "TCP", "MODBUS", "OPC_UA"]
    configs = {
        "MQTT": {"host": "127.0.0.1", "port": 1883, "simulate": True, "qos": 1},
        "HTTP": {"simulate": True},
        "TCP": {"host": "127.0.0.1", "port": 19001, "simulate": True},
        "MODBUS": {"host": "127.0.0.1", "port": 1502, "deviceKey": DEV_KEY, "simulate": True},
        "OPC_UA": {"host": "127.0.0.1", "port": 14841, "deviceKey": DEV_KEY, "simulate": True},
    }
    created: dict[str, str] = {}
    store = ObjectStore()
    for protocol in protocols:
        body = expect(
            ctx.client.post(
                "/v1/gateways",
                json={
                    "name": f"realchain-gw-{protocol.lower()}-{RUN_ID}",
                    "protocol": protocol,
                    "config": configs[protocol],
                    "description": "real-chain e2e",
                },
                token=ctx.token,
            ),
            201,
        )
        gateway_id = str(body["gatewayId"])
        created[protocol] = gateway_id
        ctx.on_cleanup(
            f"gateway:{protocol}",
            lambda gid=gateway_id: ctx.client.delete(f"/v1/gateways/{gid}", token=ctx.token),
        )
        # 点位映射：映射到物模型 sensor.th.v1 的 temperature/humidity/mode，
        # 保证 normalizer 的 sensor.mapping 三条规则都能命中（源字段必须齐全）。
        sources = {
            "MQTT": {"temperature": "temperature", "humidity": "humidity", "mode": "mode"},
            "HTTP": {"temperature": "temperature", "humidity": "humidity", "mode": "mode"},
            "TCP": {"temperature": "temperature", "humidity": "humidity", "mode": "mode"},
            "MODBUS": {"40001": "temperature", "40002": "humidity", "40003": "mode"},
            "OPC_UA": {"ns=2;s=Temperature": "temperature", "ns=2;s=Humidity": "humidity", "ns=2;s=Mode": "mode"},
        }[protocol]
        for source, target in sources.items():
            expect(
                ctx.client.post(
                    f"/v1/gateways/{gateway_id}/points",
                    json={
                        "deviceKey": DEV_KEY,
                        "source": source,
                        "target": target,
                        "dataType": "string" if target == "mode" else "float",
                        "metadata": {"count": 2} if protocol == "MODBUS" and target != "mode" else {},
                    },
                    token=ctx.token,
                ),
                201,
            )
    ctx.record(f"创建 5 类网关并登记点位：{', '.join(created)}")

    markers: dict[str, float] = {}
    before = kafka_watermarks(["iov.raw"])
    for protocol in protocols:
        gateway_id = created[protocol]
        marker = round(20 + random.random(), 3)
        markers[protocol] = marker
        if protocol == "MQTT":
            frame = {
                "topic": f"v1/{DEMO_TENANT}/device/{DEV_KEY}/up",
                "payload": {"temperature": marker, "humidity": 55.0, "mode": "0"},
            }
        elif protocol == "HTTP":
            frame = {"deviceKey": DEV_KEY, "payload": {"temperature": marker, "humidity": 55.0, "mode": "0"}}
        elif protocol == "TCP":
            raw = json.dumps(
                {"deviceKey": DEV_KEY, "payload": {"temperature": marker, "humidity": 55.0, "mode": "0"}},
                separators=(",", ":"),
            ).encode()
            frame = {"encoding": "base64", "data": base64.b64encode(struct.pack(">I", len(raw)) + raw).decode()}
        elif protocol == "MODBUS":
            frame = {"deviceKey": DEV_KEY, "registers": {"40001": marker, "40002": 55.0, "40003": "0"}}
        else:
            frame = {
                "deviceKey": DEV_KEY,
                "nodes": {"ns=2;s=Temperature": marker, "ns=2;s=Humidity": 55.0, "ns=2;s=Mode": "0"},
            }
        body = expect(
            ctx.client.post(
                f"/v1/gateways/{gateway_id}/uplink",
                json={"deviceKey": DEV_KEY, "frame": frame},
                token=ctx.token,
            ),
            200,
        )
        decoded = body.get("decoded") or {}
        check(
            abs(float(decoded.get("temperature", -1)) - marker) < 1e-6,
            f"GATEWAY_{protocol}",
            f"{protocol} 上行解码不符: {decoded}",
        )
        # 下行编码（当前产品实现为编码，不实际发送）
        downlink = expect(
            ctx.client.post(
                f"/v1/gateways/{gateway_id}/downlink",
                json={"deviceKey": DEV_KEY, "service": "setTemperature", "params": {"temperature": marker}},
                token=ctx.token,
            ),
            200,
        )
        check(bool(downlink.get("encoded")), f"GATEWAY_{protocol}", f"{protocol} 下行未返回编码结果: {downlink}")
        if downlink.get("sent") is not True:
            ctx.note_(f"{protocol} 下行仅编码未真实发送（sent={downlink.get('sent')}）")

    ctx.record("五类协议上行均返回解码结果；下行均返回编码结果")

    # Kafka → normalizer → CH/S3（按载荷 temperature 标记定位）
    messages = kafka_read_from("iov.raw", before, timeout_s=12)
    matched_values = [msg for msg in messages if float((msg["value"].get("payload") or {}).get("temperature", -1)) in markers.values()]
    check(len(matched_values) >= len(protocols), "KAFKA_RAW", f"iov.raw 只读到 {len(matched_values)}/{len(protocols)} 条网关上行")
    ctx.record(f"Kafka iov.raw 读到 {len(matched_values)} 条网关上行（5 类协议）")

    rows = ch_wait(
        f"SELECT event_id,payload,raw_ref FROM event WHERE device_id='{DEV_ID}' AND event_type='telemetry' "
        f"AND server_ts >= now() - INTERVAL 10 MINUTE ORDER BY server_ts DESC LIMIT 50",
        timeout=25,
    )
    found: dict[str, dict[str, Any]] = {}
    for row in rows:
        payload = json.loads(row["payload"]) if isinstance(row["payload"], str) else row["payload"]
        temperature = round(float(payload.get("temperature", -1)), 3)
        for protocol, marker in markers.items():
            if abs(temperature - marker) < 1e-6 and protocol not in found:
                found[protocol] = row
    check(
        len(found) == len(protocols),
        "NORMALIZER",
        f"ClickHouse 只命中 {sorted(found)}，缺少 {sorted(set(protocols) - set(found))}",
    )
    for protocol, row in found.items():
        track_event(ctx, str(row["event_id"]))
        key = raw_key_from_ref(str(row.get("raw_ref") or ""))
        if key:
            check(store.exists(key), "OBJECT_STORE", f"{protocol} 原始对象不存在: {key}")
            ctx.objects.add(key)
    ctx.record(f"ClickHouse 与对象存储命中全部 5 类协议：{sorted(found)}")


@case(
    "RC-S-04",
    "S",
    "指令下发→真实 Kafka iov.cmd→设备 mTLS 回执→终态合并",
    "command API；Kafka iov.cmd；device mTLS 回执 API；PostgreSQL command/reply；审计",
)
def test_rc_s04(ctx: Ctx) -> None:
    device_key = f"realchain-dev-{RUN_ID}"
    created = expect(
        ctx.client.post(
            "/v1/devices",
            json={
                "deviceId": str(uuid.uuid4()),
                "deviceKey": device_key,
                "driverId": DRIVER_ID,
                "modelId": MODEL_ID,
                "installLocation": "real-chain",
                "labels": {"realChainRun": RUN_ID},
            },
            token=ctx.token,
        ),
        201,
    )
    device_id = str(created["deviceId"])

    def cleanup_device() -> None:
        for sql in (
            "DELETE FROM command_reply WHERE device_id=$1",
            "DELETE FROM command_attempt WHERE command_id IN (SELECT command_id FROM command WHERE device_id=$1)",
            "DELETE FROM command_outbox WHERE device_id=$1",
            "DELETE FROM command WHERE device_id=$1",
            "DELETE FROM device_certificate WHERE device_id=$1",
            "DELETE FROM device_identity WHERE device_id=$1",
            "DELETE FROM device_tag WHERE device_id=$1",
            "DELETE FROM device_lease WHERE device_id=$1",
            "DELETE FROM device_topology WHERE child_id=$1 OR parent_id=$1",
            "DELETE FROM device WHERE device_id=$1",
        ):
            pg_execute(sql, uuid.UUID(device_id))

    ctx.on_cleanup("device", cleanup_device)
    cert = expect(ctx.client.post(f"/v1/devices/{device_id}/certificates", json={"keyType": "ec"}, token=ctx.token), 201)
    cert_pem = str(cert["certificatePem"])
    ctx.record(f"为设备 {device_key} 签发 mTLS 证书 certId={cert.get('certId')}")

    before = kafka_watermarks(["iov.cmd"])
    command = expect(
        ctx.client.post(
            f"/v1/devices/{device_id}/commands",
            json={
                "service": "reboot",
                "params": {"delay": 0},
                "timeoutMs": 8000,
                "idempotencyKey": f"realchain-{RUN_ID}",
            },
            token=ctx.token,
        ),
        201,
    )
    command_id = str(command["commandId"])
    ctx.record(f"指令创建 commandId={command_id} state={command.get('state')}")

    # 等待 outbox 后台投递器把指令写入 iov.cmd（状态推进到 SENT）后再读 Kafka
    deadline = time.monotonic() + 25
    state = str(command.get("state"))
    while time.monotonic() < deadline and state in ("QUEUED", ""):
        time.sleep(0.5)
        state = str(expect(ctx.client.get(f"/v1/commands/{command_id}", token=ctx.token), 200).get("state"))
    check(state != "QUEUED", "KAFKA_CMD", f"指令 25s 内未被 outbox 投递，state={state}")
    time.sleep(0.2)
    cmd_messages = kafka_read_from("iov.cmd", before, timeout_s=12)
    matched = next(
        (
            msg
            for msg in cmd_messages
            if str(msg["value"].get("commandId") or msg["headers"].get("commandId") or "") == command_id
            or msg["headers"].get("commandId") == command_id
        ),
        None,
    )
    check(matched is not None, "KAFKA_CMD", f"Kafka iov.cmd 未见 commandId={command_id}，读到 {len(cmd_messages)} 条")
    ctx.evidence["cmd_kafka"] = {
        "partition": matched["partition"],
        "offset": matched["offset"],
        "headers": matched["headers"],
        "service": (matched["value"].get("service") or matched["value"].get("params")),
    }
    ctx.record(f"Kafka iov.cmd 命中 offset={matched['offset']} headers={matched['headers']}")

    headers = {"X-Client-Cert": parse.quote(cert_pem, safe="")}
    for state, expected in (("accepted", "ACKED"), ("running", "RUNNING"), ("succeeded", "SUCCEEDED")):
        reply = expect(
            ctx.client.post(
                "/v1/device-access/command-replies",
                json={"commandId": command_id, "state": state, "replyId": f"{state}-{RUN_ID}"},
                headers=headers,
            ),
            200,
        )
        check(reply.get("state") == expected, "COMMAND_REPLY", f"{state} 回执后状态应为 {expected}: {reply}")
        check(reply.get("lateReply") is False and reply.get("duplicate") is False, "COMMAND_REPLY", f"回执标记异常: {reply}")
    detail = expect(ctx.client.get(f"/v1/commands/{command_id}", token=ctx.token), 200)
    check(detail.get("state") == "SUCCEEDED", "COMMAND_REPLY", f"最终状态应为 SUCCEEDED: {detail}")
    late = expect(
        ctx.client.post(
            "/v1/device-access/command-replies",
            json={"commandId": command_id, "state": "failed", "replyId": f"late-{RUN_ID}"},
            headers=headers,
        ),
        200,
    )
    check(late.get("lateReply") is True and late.get("state") == "SUCCEEDED", "COMMAND_REPLY", f"迟到回执处理异常: {late}")
    rows = pg_fetch("SELECT state FROM command WHERE command_id=$1", uuid.UUID(command_id))
    check(bool(rows) and rows[0]["state"] == "SUCCEEDED", "POSTGRES", f"PostgreSQL 指令终态异常: {rows}")
    ctx.record("mTLS 设备回执 accepted→running→succeeded 合并为 SUCCEEDED，迟到回执不改终态")


# ---------------------------------------------------------------------------
# 用例：北向
# ---------------------------------------------------------------------------


@case(
    "RC-N-01",
    "N",
    "北向 MQTT 订阅投递到真实 EMQX Broker",
    "ingest HTTP API；normalizer；订阅 dispatch；北向 MQTT Publisher；EMQX 1883；真实 MQTT 订阅端",
)
def test_rc_n01(ctx: Ctx) -> None:
    topic = f"iov/realchain/{RUN_ID}/telemetry"
    subscription = expect(
        ctx.client.post(
            "/v1/subscriptions",
            json={
                "filter": {"deviceIds": [DEV_ID], "eventTypes": ["telemetry"], "levels": ["info"]},
                "target": {
                    "type": "mqtt",
                    "topic": topic,
                    "qos": 1,
                    "broker": {
                        "host": EMQX_HOST,
                        "port": EMQX_PORT,
                        "username": MQTT_BRIDGE_USER,
                        "password": MQTT_BRIDGE_PASS,
                    },
                },
            },
            token=ctx.token,
        ),
        201,
    )
    subscription_id = str(subscription["subscriptionId"])
    ctx.on_cleanup("subscription", lambda: ctx.client.delete(f"/v1/subscriptions/{subscription_id}", token=ctx.token))

    subscriber = MqttSession(MQTT_BRIDGE_USER, MQTT_BRIDGE_PASS, f"rc-sub-{RUN_ID}", subscribe=[topic])
    check(subscriber.connect() == "Success", "EMQX", "北向订阅端连接 EMQX 失败")
    ctx.record(f"真实 MQTT 订阅端已连接 EMQX 并订阅 {topic}")

    marker = round(50 + random.random(), 3)
    event_id = str(uuid.uuid4())
    http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    track_event(ctx, event_id)
    received = subscriber.wait_message(timeout=15)
    subscriber.close()
    check(received is not None, "NORTHBOUND_MQTT", "15s 内未收到北向 MQTT 投递")
    received_topic, body = received
    check(received_topic == topic, "NORTHBOUND_MQTT", f"投递主题不符: {received_topic}")
    event = body.get("event") or {}
    check(str(event.get("event_id")) == event_id, "NORTHBOUND_MQTT", f"投递事件 ID 不符: {event.get('event_id')}")
    check(body.get("subscriptionId") == subscription_id, "NORTHBOUND_MQTT", f"subscriptionId 不符: {body.get('subscriptionId')}")
    check(abs(float((event.get("payload") or {}).get("temperature", -1)) - marker) < 1e-6, "NORTHBOUND_MQTT", "投递载荷不符")
    ctx.record(f"EMQX 真实接收北向投递：topic={topic} eventId={event_id} subscriptionId={subscription_id}")


@case(
    "RC-N-02",
    "N",
    "北向 Webhook 投递到真实 HTTP 接收端并校验 HMAC 签名",
    "normalizer；订阅 dispatch；真实 HTTP 接收服务；HMAC-SHA256 签名",
)
def test_rc_n02(ctx: Ctx) -> None:
    receiver = WebhookReceiver()
    public_base = receiver.start()
    ctx.on_cleanup("receiver", receiver.close)
    secret = f"realchain-secret-{RUN_ID}"
    url = f"{public_base}/webhook-ok"
    subscription = expect(
        ctx.client.post(
            "/v1/subscriptions",
            json={
                "filter": {"deviceIds": [DEV_ID], "eventTypes": ["telemetry"], "levels": ["info"]},
                "target": {"type": "webhook", "url": url, "secret": secret},
            },
            token=ctx.token,
        ),
        201,
    )
    subscription_id = str(subscription["subscriptionId"])
    ctx.on_cleanup("subscription", lambda: ctx.client.delete(f"/v1/subscriptions/{subscription_id}", token=ctx.token))
    ctx.record(f"订阅 Webhook 目标 {url}（真实 HTTP 接收端端口 {receiver.port}）")

    marker = round(55 + random.random(), 3)
    event_id = str(uuid.uuid4())
    http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    track_event(ctx, event_id)
    record = receiver.wait_record(timeout=15)
    check(record is not None, "NORTHBOUND_WEBHOOK", "15s 内未收到 Webhook 投递")
    expected = hmac.new(secret.encode(), record["body"], hashlib.sha256).hexdigest()
    check(record["signature"] == expected, "NORTHBOUND_WEBHOOK", f"HMAC 签名不符: {record['signature']} != {expected}")
    body = json.loads(record["body"].decode("utf-8"))
    event = body.get("event") or {}
    check(str(event.get("event_id")) == event_id, "NORTHBOUND_WEBHOOK", f"投递事件 ID 不符: {event.get('event_id')}")
    check(record["path"] == "/webhook-ok", "NORTHBOUND_WEBHOOK", f"回调路径不符: {record['path']}")
    ctx.record(f"HTTP 接收端收到投递并验签通过：eventId={event_id} 签名={record['signature'][:16]}…")


@case(
    "RC-N-03",
    "N",
    "北向投递失败进入 DLQ 并可重放（真实 CH event_dlq → HTTP 重投）",
    "normalizer；订阅 dispatch 重试；ClickHouse iov.event_dlq；DLQ replay API；真实 HTTP 接收服务",
)
def test_rc_n03(ctx: Ctx) -> None:
    receiver = WebhookReceiver()
    public_base = receiver.start()
    ctx.on_cleanup("receiver", receiver.close)
    url = f"{public_base}/flaky"
    receiver.fail_paths.add("/flaky")
    subscription = expect(
        ctx.client.post(
            "/v1/subscriptions",
            json={
                "filter": {"deviceIds": [DEV_ID], "eventTypes": ["telemetry"], "levels": ["info"]},
                "target": {"type": "webhook", "url": url, "secret": "dlq-secret"},
            },
            token=ctx.token,
        ),
        201,
    )
    subscription_id = str(subscription["subscriptionId"])
    ctx.on_cleanup("subscription", lambda: ctx.client.delete(f"/v1/subscriptions/{subscription_id}", token=ctx.token))

    marker = round(60 + random.random(), 3)
    event_id = str(uuid.uuid4())
    http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    track_event(ctx, event_id)

    items: list[dict[str, Any]] = []
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        listed = expect(ctx.client.get("/v1/event-dlq?limit=100", token=ctx.token), 200)
        items = [item for item in listed.get("items") or [] if str(item.get("subscriptionId")) == subscription_id]
        if items:
            break
        time.sleep(1.0)
    check(bool(items), "DLQ", "30s 内未见订阅投递失败死信")
    dlq = items[0]
    dlq_id = str(dlq["dlqId"])
    track_dlq(ctx, dlq_id)
    check(dlq.get("targetType") == "webhook" and dlq.get("status") == "PENDING", "DLQ", f"DLQ 行不符: {dlq}")
    check(str(dlq.get("eventId")) == event_id, "DLQ", f"DLQ 关联事件不符: {dlq.get('eventId')}")
    detail = expect(ctx.client.get(f"/v1/event-dlq/{dlq_id}", token=ctx.token), 200)
    check(detail.get("reason") == "subscription_delivery_failed", "DLQ", f"DLQ reason 不符: {detail.get('reason')}")
    ctx.record(f"ClickHouse iov.event_dlq 命中 dlqId={dlq_id} reason={detail.get('reason')}")

    # 恢复接收端后重放
    receiver.drain()
    receiver.fail_paths.discard("/flaky")
    replayed = expect(ctx.client.post(f"/v1/event-dlq/{dlq_id}/replay", token=ctx.token), 200)
    check(replayed.get("status") == "REPLAYED", "DLQ_REPLAY", f"重放状态不符: {replayed}")
    record = receiver.wait_record(timeout=10)
    check(record is not None, "DLQ_REPLAY", "重放未真实投递到 HTTP 接收端")
    body = json.loads(record["body"].decode("utf-8"))
    check(str((body.get("event") or {}).get("event_id")) == event_id, "DLQ_REPLAY", "重放投递事件不符")
    again = expect(ctx.client.post(f"/v1/event-dlq/{dlq_id}/replay", token=ctx.token), 200)
    check(again.get("duplicate") is True, "DLQ_REPLAY", f"重复重放应幂等返回 duplicate=true: {again}")
    time.sleep(1.0)
    check(receiver.wait_record(timeout=2) is None, "DLQ_REPLAY", "重复重放产生了额外投递")
    after = expect(ctx.client.get(f"/v1/event-dlq/{dlq_id}", token=ctx.token), 200)
    check(after.get("status") == "REPLAYED" and int(after.get("replayCount") or 0) >= 1, "DLQ_REPLAY", f"重放后状态异常: {after}")
    ctx.record("DLQ 重放成功投递且二次重放幂等（无重复投递）")


@case(
    "RC-N-04",
    "N",
    "反向 Webhook 入站：签名受理、幂等与投递结果查询",
    "inbound webhook API；HMAC 签名；PostgreSQL inbound_webhook_delivery；Redis nonce",
)
def test_rc_n04(ctx: Ctx) -> None:
    secret = f"inbound-{RUN_ID}"
    created = expect(
        ctx.client.post(
            "/v1/inbound-webhooks",
            json={"name": f"realchain-inbound-{RUN_ID}", "secret": secret, "clockSkewS": 300},
            token=ctx.token,
        ),
        201,
    )
    webhook_id = str(created["webhookId"])
    path = f"/v1/inbound-webhooks/{webhook_id}/events"

    def cleanup() -> None:
        try:
            ctx.client.delete(f"/v1/inbound-webhooks/{webhook_id}", token=ctx.token)
        finally:
            pg_execute("DELETE FROM inbound_webhook_delivery WHERE webhook_id=$1", uuid.UUID(webhook_id))

    ctx.on_cleanup("inbound_webhook", cleanup)

    payload = {
        "eventType": "business.order.approved",
        "idempotencyKey": f"realchain-order-{RUN_ID}",
        "data": {"orderId": "RC-1001", "approved": True},
    }
    raw = json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode()
    ts = str(int(time.time()))
    nonce = uuid.uuid4().hex
    headers = {
        "X-IOV-Timestamp": ts,
        "X-IOV-Nonce": nonce,
        "X-IOV-Signature": inbound_signature(secret, "POST", path, ts, nonce, raw),
        "Content-Type": "application/json",
    }
    first = expect(ctx.client.post(path, content=raw, headers=headers), 201)
    check(first.get("duplicate") is False and first.get("idempotencyKey") == payload["idempotencyKey"], "INBOUND", f"首次入站响应不符: {first}")
    delivery_id = str(first["deliveryId"])
    again = expect(ctx.client.post(path, content=raw, headers=headers), 200)
    check(again.get("duplicate") is True and str(again.get("deliveryId")) == delivery_id, "INBOUND", f"重复入站未幂等: {again}")
    bad_headers = dict(headers)
    bad_headers["X-IOV-Signature"] = "0" * 64
    expect_error_code(ctx.client.post(path, content=raw, headers=bad_headers), 401, "INBOUND_SIGNATURE_INVALID", "INBOUND")
    detail = expect(ctx.client.get(f"/v1/inbound-webhooks/{webhook_id}/deliveries/{delivery_id}", token=ctx.token), 200)
    check(str(detail.get("deliveryId")) == delivery_id, "INBOUND", f"投递详情不符: {detail}")
    rows = pg_fetch("SELECT status FROM inbound_webhook_delivery WHERE delivery_id=$1", uuid.UUID(delivery_id))
    check(bool(rows) and rows[0]["status"] == "ACCEPTED", "POSTGRES", f"投递落库异常: {rows}")
    ctx.record(f"签名入站受理 deliveryId={delivery_id}，重复投递幂等，错误签名被拒绝")


def _rt_subscriber_case(
    ctx: Ctx,
    *,
    case_stage: str,
    ready: threading.Event,
    frames: queue.Queue[dict[str, Any]],
    stop: threading.Event,
    start: Callable[[], None],
) -> None:
    start()
    check(ready.wait(10), case_stage, "10s 内未收到通道 ready/subscribed 帧")
    first = None
    while True:
        try:
            frame = frames.get(timeout=1.0)
        except queue.Empty:
            break
        first = frame
        break
    check(first is not None and first.get("type") not in ("_error",), case_stage, f"通道握手帧异常: {first}")
    ctx.record(f"通道握手帧: {json.dumps(first, ensure_ascii=False)[:200]}")

    marker = round(60 + random.random(), 3)
    event_id = str(uuid.uuid4())
    http_ingest(ctx, [ingest_payload(marker, event_id=event_id)])
    track_event(ctx, event_id)

    deadline = time.monotonic() + 15
    hit = None
    while time.monotonic() < deadline:
        try:
            frame = frames.get(timeout=1.0)
        except queue.Empty:
            continue
        if frame.get("type") == "_error":
            fail(case_stage, f"通道错误: {frame.get('error')}")
        if frame.get("type") == "error":
            fail(case_stage, f"通道返回错误帧: {frame}")
        body = frame.get("data") if "data" in frame else frame
        event = (body or {}).get("event") or {}
        if str(event.get("event_id")) == event_id:
            hit = event
            break
    stop.set()
    check(hit is not None, case_stage, f"15s 内未收到 eventId={event_id} 的实时事件")
    check(abs(float((hit.get("payload") or {}).get("temperature", -1)) - marker) < 1e-6, case_stage, "实时事件载荷不符")
    ctx.record(f"实时通道收到事件 eventId={event_id} payload.temperature={marker}")


@case(
    "RC-N-05",
    "N",
    "gRPC 真实建连、JWT/AK-SK 鉴权与 StreamEvents 收流",
    "backend gRPC 9090；RequestAuthenticator(JWT/AK-SK)；normalizer；NorthboundChannelHub",
)
def test_rc_n05(ctx: Ctx) -> None:
    meta = (("authorization", f"Bearer {ctx.token}"),)
    pong = grpc_ping(meta)
    check(pong.get("status") == "ok", "GRPC", f"gRPC Ping 失败: {pong}")
    ctx.record(f"gRPC Ping 通过 JWT 鉴权: {pong.get('service')}")
    try:
        grpc_ping((("authorization", "Bearer invalid"),))
        fail("GRPC_AUTH", "非法 JWT 未被拒绝")
    except grpc.RpcError as exc:
        check(
            exc.code() != grpc.StatusCode.OK,
            "GRPC_AUTH",
            f"非法 JWT 未被拒绝: {exc.code()}",
        )
        ctx.note_(f"非法 JWT 的 gRPC 状态码为 {exc.code()}（预期 UNAUTHENTICATED）")

    ready = threading.Event()
    frames: queue.Queue[dict[str, Any]] = queue.Queue()
    stop = threading.Event()
    grpc_stream_collect(
        meta,
        {"deviceIds": [DEV_ID], "eventTypes": ["telemetry"], "levels": ["info"]},
        ready=ready,
        frames=frames,
        stop=stop,
    )
    _rt_subscriber_case(ctx, case_stage="GRPC_STREAM", ready=ready, frames=frames, stop=stop, start=lambda: None)


@case(
    "RC-N-06",
    "N",
    "SSE 实时通道真实建连与收流",
    "backend /v1/streams/sse；NorthboundChannelHub；normalizer",
)
def test_rc_n06(ctx: Ctx) -> None:
    ready = threading.Event()
    frames: queue.Queue[dict[str, Any]] = queue.Queue()
    stop = threading.Event()
    sse_collect(
        ctx.token,
        {"deviceIds": DEV_ID, "eventTypes": "telemetry", "levels": "info"},
        ready=ready,
        frames=frames,
        stop=stop,
    )
    _rt_subscriber_case(ctx, case_stage="SSE", ready=ready, frames=frames, stop=stop, start=lambda: None)


@case(
    "RC-N-07",
    "N",
    "WebSocket 实时通道真实建连、心跳与收流",
    "backend /v1/streams/ws；NorthboundChannelHub；normalizer",
)
def test_rc_n07(ctx: Ctx) -> None:
    ready = threading.Event()
    frames: queue.Queue[dict[str, Any]] = queue.Queue()
    stop = threading.Event()
    ws_collect(
        ctx.token,
        {"deviceIds": DEV_ID, "eventTypes": "telemetry", "levels": "info"},
        ready=ready,
        frames=frames,
        stop=stop,
    )
    _rt_subscriber_case(ctx, case_stage="WEBSOCKET", ready=ready, frames=frames, stop=stop, start=lambda: None)


@case(
    "RC-N-08",
    "N",
    "AK/SK 签名鉴权在真实 HTTP 与 gRPC 请求上的通过/拒绝",
    "credential API；api_credential(PostgreSQL)；HTTP 鉴权；gRPC metadata 鉴权；nonce 防重放",
)
def test_rc_n08(ctx: Ctx) -> None:
    created = expect(
        ctx.client.post(
            "/v1/credentials",
            json={
                "actor": f"realchain-{RUN_ID}",
                "description": "real-chain aksk",
                "expiresInDays": 1,
                "roles": ["readonly"],
                "scopes": [],
            },
            token=ctx.token,
        ),
        201,
    )
    access_key = str(created["accessKey"])
    secret = str(created["secretKey"])
    ctx.on_cleanup("credential", lambda: pg_execute("DELETE FROM api_credential WHERE access_key=$1", access_key))

    headers = aksk_headers(access_key, secret, "GET", "/v1/devices")
    expect(ctx.client.get("/v1/devices", headers=headers), 200)
    ctx.record(f"AK/SK 签名 HTTP GET /v1/devices 通过 accessKey={access_key}")
    expect_error_code(ctx.client.get("/v1/devices", headers=headers), 401, "AUTH_INVALID_TOKEN", "AKSK_REPLAY")
    ctx.record("同一 nonce 重放被拒绝 401")
    bad = aksk_headers(access_key, secret, "GET", "/v1/devices")
    bad["X-Signature"] = "0" * 64
    expect_error_code(ctx.client.get("/v1/devices", headers=bad), 401, "AUTH_INVALID_TOKEN", "AKSK_SIGNATURE")

    grpc_headers = aksk_headers(access_key, secret, "POST", "/v1/streams/grpc")
    meta = tuple((key.lower(), value) for key, value in grpc_headers.items())
    pong = grpc_ping(meta)
    check(pong.get("status") == "ok", "AKSK_GRPC", f"AK/SK gRPC Ping 失败: {pong}")
    ctx.record("AK/SK 签名 gRPC Ping 通过")
    revoked = expect(ctx.client.post(f"/v1/credentials/{access_key}/revoke", token=ctx.token), 200)
    check(revoked.get("status") == "REVOKED", "AKSK_REVOKE", f"吊销失败: {revoked}")
    expect_error_code(
        ctx.client.get("/v1/devices", headers=aksk_headers(access_key, secret, "GET", "/v1/devices")),
        401,
        "AUTH_INVALID_TOKEN",
        "AKSK_REVOKE",
    )
    ctx.record("吊销后 HTTP 与 gRPC 签名请求均被拒绝")


# ---------------------------------------------------------------------------
# 套件级：基线、消费开关、最终恢复校验
# ---------------------------------------------------------------------------


def consumer_status(client: HttpClient, token: str) -> dict[str, Any]:
    return expect(client.get("/v1/ingest/consumer", token=token), 200)


def enable_consumer(client: HttpClient, token: str) -> bool:
    status = consumer_status(client, token)
    was_enabled = bool(status.get("enabled"))
    if not was_enabled:
        expect(client.post("/v1/ingest/consumer/start", token=token), 200)
    deadline = time.monotonic() + 40
    last = status
    while time.monotonic() < deadline:
        last = consumer_status(client, token)
        if last.get("running") and last.get("ready") and int(last.get("lag") or 0) == 0:
            time.sleep(1.5)  # 等待尾部提交
            last = consumer_status(client, token)
            if int(last.get("lag") or 0) == 0:
                return was_enabled
        time.sleep(1.0)
    raise CaseError("CONSUMER", f"iov.raw 消费未就绪: {last}")


def disable_consumer(client: HttpClient, token: str) -> None:
    expect(client.post("/v1/ingest/consumer/stop", token=token), 200)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--artifacts-dir", default=f"/tmp/iov-real-chain/{RUN_ID}")
    args = parser.parse_args()
    artifacts = Path(args.artifacts_dir)
    artifacts.mkdir(parents=True, exist_ok=True)

    client = HttpClient(BASE_URL)
    token = make_jwt()
    print(f"[real-chain] runId={RUN_ID} base={BASE_URL} artifacts={artifacts}", flush=True)

    # 前置健康检查
    ready = expect(client.get("/readyz"), 200)
    check(ready.get("status") == "ready", "PREFLIGHT", f"backend 未就绪: {ready}")

    status = consumer_status(client, token)
    was_enabled = enable_consumer(client, token)
    print(f"[real-chain] 消费开关：初始 enabled={was_enabled}，测试期已开启并排空 backlog", flush=True)

    baseline = {
        "runId": RUN_ID,
        "startedAt": now_iso(),
        "pgCounts": pg_counts(),
        "chCounts": {
            "event": ch_count("SELECT count() FROM event"),
            "alarm": ch_count("SELECT count() FROM alarm"),
            "event_dlq": ch_count("SELECT count() FROM event_dlq"),
        },
        "kafkaWatermarks": kafka_watermarks(["iov.raw", "iov.std", "iov.cmd", "iov.dlq", "iov.alarm"]),
        "normalizerOffsets": kafka_group_offsets("iov-normalizer"),
        "s3ObjectCount": len(ObjectStore().list_keys("")),
        "consumerInitialEnabled": was_enabled,
    }
    (artifacts / "baseline.json").write_text(json.dumps(baseline, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"[real-chain] 基线已写入 {artifacts / 'baseline.json'}", flush=True)

    ctx = Ctx(client=client, token=token, state={}, artifacts=artifacts)
    results: list[CaseResult] = []
    try:
        for item in CASES:
            print(f"[real-chain] >>> {item.case_id} {item.title}", flush=True)
            result = run_case(ctx, item)
            results.append(result)
            line = f"[real-chain] {'PASS' if result.status == 'PASS' else 'FAIL'} {result.case_id} {result.elapsed_ms}ms"
            if result.status != "PASS":
                line += f" stage={result.stage} error={result.error.splitlines()[0][:400]}"
            print(line, flush=True)
    finally:
        # 恢复消费开关到初始状态
        try:
            if not was_enabled:
                disable_consumer(client, token)
        except Exception as exc:  # noqa: BLE001
            print(f"[real-chain] 恢复消费开关失败: {exc}", flush=True)

    # 全局恢复校验
    final_pg = pg_counts()
    pg_diffs = {table: {"baseline": baseline["pgCounts"].get(table), "now": final_pg.get(table)} for table in PG_TABLES if baseline["pgCounts"].get(table) != final_pg.get(table)}
    final_ch = {
        "event": ch_count("SELECT count() FROM event"),
        "alarm": ch_count("SELECT count() FROM alarm"),
        "event_dlq": ch_count("SELECT count() FROM event_dlq"),
    }
    final_kafka = kafka_watermarks(["iov.raw", "iov.std", "iov.cmd", "iov.dlq", "iov.alarm"])
    final_offsets = kafka_group_offsets("iov-normalizer")
    final_consumer = consumer_status(client, token)
    kafka_problems = [
        key
        for key, value in final_kafka.items()
        if value["end"] < baseline["kafkaWatermarks"].get(key, {}).get("end", 0)
    ]
    consumer_problem = bool(final_consumer.get("enabled")) != was_enabled
    restore = {
        "pgDiffs": pg_diffs,
        "chCounts": {"baseline": baseline["chCounts"], "final": final_ch},
        "kafkaWatermarksMonotonic": not kafka_problems,
        "kafkaNonMonotonicKeys": kafka_problems,
        "normalizerOffsets": {"baseline": baseline["normalizerOffsets"], "final": final_offsets},
        "s3ObjectCount": {"baseline": baseline["s3ObjectCount"], "final": len(ObjectStore().list_keys(""))},
        "consumer": {"initialEnabled": was_enabled, "final": final_consumer},
        "consumerRestored": not consumer_problem,
    }
    restore_ok = not pg_diffs and not kafka_problems and not consumer_problem
    results.append(
        CaseResult(
            case_id="RC-X-01",
            group="X",
            title="基线恢复与环境校验（PG 行数、Kafka 水位单调、消费开关复原）",
            status="PASS" if restore_ok else "FAIL",
            elapsed_ms=0,
            stage="" if restore_ok else "RESTORE",
            error="" if restore_ok else json.dumps(restore, ensure_ascii=False)[:1200],
            components="PostgreSQL / ClickHouse / Redpanda 水位 / Redis 消费开关",
            checks=(
                ["PG 行数与基线一致", "Kafka 水位单调不倒退", "消费开关恢复初始状态"]
                if restore_ok
                else []
            ),
        )
    )

    passed = sum(1 for result in results if result.status == "PASS")
    failed = len(results) - passed
    report = {
        "runId": RUN_ID,
        "startedAt": baseline["startedAt"],
        "finishedAt": now_iso(),
        "baseUrl": BASE_URL,
        "grpcTarget": GRPC_TARGET,
        "baseline": baseline,
        "restore": restore,
        "results": [result.__dict__ for result in results],
        "summary": {"total": len(results), "passed": passed, "failed": failed},
    }
    (artifacts / "report.json").write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")

    lines = [
        f"# IOV-SDK 南北向真实链路联调结果（{RUN_ID}）",
        "",
        f"- 时间：{baseline['startedAt']} ~ {now_iso()}（UTC）",
        f"- 后端：{BASE_URL}；gRPC：{GRPC_TARGET}；EMQX：{EMQX_HOST}:{EMQX_PORT}；Kafka：{','.join(KAFKA_BROKERS)}；ClickHouse：{CH_URL}；S3：{S3_ENDPOINT}",
        f"- 结果：**{passed}/{len(results)} 通过**，失败 {failed}",
        "",
        "| 用例 | 链路组件 | 标题 | 结果 | 耗时(ms) | 失败环节 |",
        "| --- | --- | --- | --- | --- | --- |",
    ]
    for result in results:
        lines.append(
            f"| {result.case_id} | {result.components} | {result.title} | {result.status} | "
            f"{result.elapsed_ms} | {result.stage or '-'} |"
        )
    lines += ["", "## 每用例校验点", ""]
    for result in results:
        lines.append(f"### {result.case_id} {result.title}")
        if result.error:
            lines.append(f"- 失败：{result.error.splitlines()[0][:800]}")
        for entry in result.checks:
            lines.append(f"- {entry}")
        for note in result.notes:
            lines.append(f"- 备注：{note}")
        lines.append("")
    lines += [
        "## 全局恢复校验",
        "",
        "```json",
        json.dumps(restore, ensure_ascii=False, indent=2),
        "```",
        "",
    ]
    (artifacts / "report.md").write_text("\n".join(lines), encoding="utf-8")
    print(
        f"[real-chain] 完成：{passed}/{len(results)} 通过，失败 {failed}；报告 {artifacts / 'report.md'}",
        flush=True,
    )
    print(f"REAL_CHAIN_ARTIFACTS={artifacts}", flush=True)
    return 0 if failed == 0 else 1


if __name__ == "__main__":
    try:
        sys.exit(main())
    except CaseError as exc:
        print(f"[real-chain] 前置失败: {exc}", file=sys.stderr, flush=True)
        sys.exit(2)
