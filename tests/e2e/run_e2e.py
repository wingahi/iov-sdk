#!/usr/bin/env python3
"""IOV-SDK 端到端自动化测试脚本（Python 3.11+，仅使用标准库）。

前置：后端 Docker 环境已启动（``docker compose up -d --build``），
``http://127.0.0.1:8081/readyz`` 返回 ready。

用例编号与 ``docs/10-端到端测试用例.md`` 一一对应。执行示例：

    python3 tests/e2e/run_e2e.py
    python3 tests/e2e/run_e2e.py --json-report /tmp/iov-e2e-report.json
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import os
import secrets
import socket
import struct
import sys
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from urllib import error, parse, request

# ---------------------------------------------------------------------------
# 常量与工具
# ---------------------------------------------------------------------------

DEMO_TENANT = str(uuid.uuid5(uuid.NAMESPACE_URL, "iov-seed:tenant:demo"))
PILOT_TENANT = str(uuid.uuid5(uuid.NAMESPACE_URL, "iov-seed:tenant:pilot"))


def seeded_device_id(key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"iov-seed:device:{key}"))


def seeded_id(key: str) -> str:
    return str(uuid.uuid5(uuid.NAMESPACE_URL, f"iov-seed:{key}"))


DEV_CAM_0001 = seeded_device_id("dev-cam-0001")
DEV_TH_0001 = seeded_device_id("dev-th-0001")
DEV_TH_0004_RETIRED = seeded_device_id("dev-th-0004")
DEV_GW_0001_OFFLINE = seeded_device_id("dev-gw-0001")
DIRECT_DEVICE_KEY = "dev-th-0001"
DIRECT_DEVICE_SECRET = f"secret:{DIRECT_DEVICE_KEY}"
DRIVER_ONVIF = seeded_id("driver:onvif")

RUN_ID = time.strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(3)


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def iso_z(value: datetime) -> str:
    return value.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S.%f")[:-3] + "Z"


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def make_jwt(
    *,
    tenant_id: str,
    roles: list[str],
    secret: str,
    issuer: str,
    audience: str,
    subject: str = "e2e-runner",
    ttl_s: int = 3600,
    signing_secret: str | None = None,
) -> str:
    """签发 HS256 JWT；signing_secret 用于构造错误签名场景。"""
    now = int(time.time())
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": subject,
        "tenantId": tenant_id,
        "roles": roles,
        "iat": now,
        "exp": now + ttl_s,
    }
    if issuer:
        payload["iss"] = issuer
    if audience:
        payload["aud"] = audience
    signing_input = (
        b64url(json.dumps(header, separators=(",", ":")).encode())
        + "."
        + b64url(json.dumps(payload, separators=(",", ":")).encode())
    )
    key = (signing_secret if signing_secret is not None else secret).encode()
    signature = hmac.new(key, signing_input.encode(), hashlib.sha256).digest()
    return signing_input + "." + b64url(signature)


def canonical_manifest_body(manifest: dict[str, Any]) -> bytes:
    body = {key: value for key, value in manifest.items() if key != "signature"}
    return json.dumps(body, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()


def sign_manifest(manifest: dict[str, Any], key: str) -> dict[str, Any]:
    signature = hmac.new(key.encode(), canonical_manifest_body(manifest), hashlib.sha256).hexdigest()
    return {**manifest, "signature": {"alg": "hmac-sha256", "value": signature}}


def inbound_signature(
    secret: str, method: str, path: str, timestamp: str, nonce: str, raw_body: bytes
) -> str:
    """北向入站 Webhook 签名串：METHOD\\nPATH\\nTIMESTAMP\\nNONCE\\nSHA256(body)。"""
    canonical = (
        f"{method.upper()}\n{path}\n{timestamp}\n{nonce}\n"
        f"{hashlib.sha256(raw_body).hexdigest()}"
    )
    return hmac.new(secret.encode(), canonical.encode(), hashlib.sha256).hexdigest()


def aksk_headers(
    access_key: str,
    secret_key: str,
    method: str,
    path: str,
    body: bytes = b"",
    *,
    timestamp: str | None = None,
    nonce: str | None = None,
) -> dict[str, str]:
    """北向 AK/SK 签名头；与 CredentialService.verify 使用同一签名串。"""
    ts = timestamp or str(int(time.time()))
    n = nonce or secrets.token_hex(8)
    return {
        "X-Access-Key": access_key,
        "X-Timestamp": ts,
        "X-Nonce": n,
        "X-Signature": inbound_signature(secret_key, method, path, ts, n, body),
    }


# ---------------------------------------------------------------------------
# HTTP 客户端
# ---------------------------------------------------------------------------


class CaseError(AssertionError):
    """用例断言失败。"""


class Response:
    def __init__(
        self, method: str, path: str, status: int, headers: dict[str, str], data: Any
    ) -> None:
        self.method = method
        self.path = path
        self.status = status
        self.headers = {key.lower(): value for key, value in headers.items()}
        self.data = data

    @property
    def json(self) -> Any:
        if not isinstance(self.data, (dict, list)):
            raise CaseError(f"{self.method} {self.path} 响应不是 JSON: {self.snippet()}")
        return self.data

    def body(self) -> dict[str, Any]:
        data = self.json
        if not isinstance(data, dict):
            raise CaseError(f"{self.method} {self.path} 响应不是对象: {self.snippet()}")
        return data

    def text(self) -> str:
        if isinstance(self.data, str):
            return self.data
        return json.dumps(self.data, ensure_ascii=False)

    def snippet(self, limit: int = 500) -> str:
        raw = self.text()
        return raw if len(raw) <= limit else raw[:limit] + "..."


class Client:
    def __init__(self, base_url: str, timeout: float) -> None:
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        *,
        body: Any = None,
        token: str | None = None,
        tenant: str | None = None,
        headers: dict[str, str] | None = None,
    ) -> Response:
        url = self.base_url + path
        data: bytes | None = None
        request_headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        if token:
            request_headers["Authorization"] = f"Bearer {token}"
        if tenant:
            request_headers["X-Tenant-Id"] = tenant
        if headers:
            request_headers.update(headers)
        req = request.Request(url, data=data, headers=request_headers, method=method.upper())
        try:
            with request.urlopen(req, timeout=self.timeout) as response:
                status = response.status
                raw = response.read()
                response_headers = dict(response.headers.items())
        except error.HTTPError as exc:
            status = exc.code
            raw = exc.read()
            response_headers = dict(exc.headers.items()) if exc.headers else {}
        except error.URLError as exc:
            raise CaseError(f"连接后端失败 {url}: {exc.reason}") from exc
        parsed: Any = None
        if raw:
            text = raw.decode("utf-8", errors="replace")
            try:
                parsed = json.loads(text)
            except json.JSONDecodeError:
                parsed = text
        return Response(method.upper(), path, status, response_headers, parsed)

    def get(self, path: str, **kwargs: Any) -> Response:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, body: Any = None, **kwargs: Any) -> Response:
        return self.request("POST", path, body=body, **kwargs)

    def put(self, path: str, body: Any = None, **kwargs: Any) -> Response:
        return self.request("PUT", path, body=body, **kwargs)

    def patch(self, path: str, body: Any = None, **kwargs: Any) -> Response:
        return self.request("PATCH", path, body=body, **kwargs)

    def delete(self, path: str, **kwargs: Any) -> Response:
        return self.request("DELETE", path, **kwargs)


# ---------------------------------------------------------------------------
# WebSocket / SSE 轻量客户端（仅标准库）
# ---------------------------------------------------------------------------


class WebSocketConnection:
    def __init__(self, base_url: str, path: str, timeout: float = 5.0) -> None:
        parsed = parse.urlparse(base_url)
        self.host = parsed.hostname or "127.0.0.1"
        self.port = parsed.port or (443 if parsed.scheme == "https" else 80)
        self.sock = socket.create_connection((self.host, self.port), timeout=timeout)
        self.sock.settimeout(timeout)
        self._buffer = b""
        key = base64.b64encode(os.urandom(16)).decode("ascii")
        request = (
            f"GET {path} HTTP/1.1\r\n"
            f"Host: {self.host}:{self.port}\r\n"
            "Upgrade: websocket\r\n"
            "Connection: Upgrade\r\n"
            f"Sec-WebSocket-Key: {key}\r\n"
            "Sec-WebSocket-Version: 13\r\n\r\n"
        )
        self.sock.sendall(request.encode("ascii"))
        response = b""
        while b"\r\n\r\n" not in response:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise CaseError("WebSocket 握手未返回响应")
            response += chunk
        head, self._buffer = response.split(b"\r\n\r\n", 1)
        status_line = head.decode("latin-1").splitlines()[0]
        if " 101 " not in status_line:
            raise CaseError(f"WebSocket 握手失败: {status_line}")

    def _read_exact(self, length: int) -> bytes:
        while len(self._buffer) < length:
            chunk = self.sock.recv(4096)
            if not chunk:
                raise CaseError("WebSocket 连接已关闭")
            self._buffer += chunk
        data, self._buffer = self._buffer[:length], self._buffer[length:]
        return data

    def _send_frame(self, opcode: int, payload: bytes) -> None:
        mask = os.urandom(4)
        length = len(payload)
        header = bytearray([0x80 | opcode])
        if length < 126:
            header.append(0x80 | length)
        elif length < 65536:
            header.append(0x80 | 126)
            header.extend(struct.pack("!H", length))
        else:
            header.append(0x80 | 127)
            header.extend(struct.pack("!Q", length))
        header.extend(mask)
        masked = bytes(byte ^ mask[index % 4] for index, byte in enumerate(payload))
        self.sock.sendall(bytes(header) + masked)

    def send_json(self, payload: dict[str, Any]) -> None:
        self._send_frame(0x1, json.dumps(payload, ensure_ascii=False).encode("utf-8"))

    def recv_json(self) -> dict[str, Any]:
        while True:
            first, second = self._read_exact(2)
            opcode = first & 0x0F
            length = second & 0x7F
            if length == 126:
                length = struct.unpack("!H", self._read_exact(2))[0]
            elif length == 127:
                length = struct.unpack("!Q", self._read_exact(8))[0]
            payload = self._read_exact(length) if length else b""
            if opcode == 0x9:
                self._send_frame(0xA, payload)
                continue
            if opcode == 0x8:
                raise CaseError("WebSocket 被服务端关闭")
            if opcode in (0x1, 0x2):
                return json.loads(payload.decode("utf-8"))

    def close(self) -> None:
        try:
            self._send_frame(0x8, b"")
        except OSError:
            pass
        self.sock.close()

    def __enter__(self) -> "WebSocketConnection":
        return self

    def __exit__(self, *exc_info: Any) -> None:
        self.close()


def sse_read_event(response: Any) -> dict[str, str] | None:
    fields: dict[str, str] = {}
    while True:
        raw = response.readline()
        if not raw:
            return None
        line = raw.decode("utf-8").rstrip("\r\n")
        if line == "":
            if fields:
                return fields
            continue
        if line.startswith(":"):
            continue
        if ":" in line:
            key, value = line.split(":", 1)
            fields[key] = value.lstrip()
    return None


def sse_open(url: str, timeout: float = 5.0) -> Any:
    req = request.Request(url, headers={"Accept": "text/event-stream"})
    return request.urlopen(req, timeout=timeout)


# ---------------------------------------------------------------------------
# 断言工具
# ---------------------------------------------------------------------------


def check(condition: Any, message: str) -> None:
    if not condition:
        raise CaseError(message)


def expect_status(response: Response, *statuses: int) -> dict[str, Any]:
    if response.status not in statuses:
        raise CaseError(
            f"{response.method} {response.path} 期望状态 {statuses}，实际 {response.status}: "
            f"{response.snippet()}"
        )
    if not response.data:
        return {}
    return response.body()


def expect_error(response: Response, status: int, code: str) -> dict[str, Any]:
    body = expect_status(response, status)
    check(
        body.get("code") == code,
        f"{response.method} {response.path} 期望错误码 {code}，实际 {body.get('code')}: "
        f"{response.snippet()}",
    )
    for field_name in ("code", "message", "requestId", "details"):
        check(field_name in body, f"错误体缺少字段 {field_name}: {response.snippet()}")
    return body


def poll_task(
    client: Client, path: str, token: str, *, attempts: int = 30, interval: float = 2.0
) -> dict[str, Any]:
    last: dict[str, Any] = {}
    for _ in range(attempts):
        response = client.get(path, token=token)
        last = expect_status(response, 200)
        if last.get("status") in ("COMPLETED", "FAILED"):
            return last
        time.sleep(interval)
    raise CaseError(f"任务 {path} 轮询超时，最后状态: {json.dumps(last, ensure_ascii=False)}")


# ---------------------------------------------------------------------------
# 用例注册与上下文
# ---------------------------------------------------------------------------


@dataclass
class Case:
    case_id: str
    group: str
    title: str
    priority: str
    fn: Callable[["Context"], None]


CASES: list[Case] = []


def case(case_id: str, group: str, title: str, priority: str = "P0") -> Callable:
    def decorator(fn: Callable[[Context], None]) -> Callable[[Context], None]:
        CASES.append(Case(case_id, group, title, priority, fn))
        return fn

    return decorator


class State:
    def __init__(self) -> None:
        self._data: dict[str, Any] = {}

    def put(self, key: str, value: Any) -> Any:
        self._data[key] = value
        return value

    def need(self, key: str) -> Any:
        if key not in self._data:
            raise CaseError(f"前置依赖缺失: {key}（依赖用例可能失败）")
        return self._data[key]

    def maybe(self, key: str, default: Any = None) -> Any:
        return self._data.get(key, default)


@dataclass
class Context:
    client: Client
    tokens: dict[str, str]
    state: State
    driver_signing_key: str
    cleanup_devices: list[str] = field(default_factory=list)
    cleanup_gateways: list[str] = field(default_factory=list)


@dataclass
class CaseResult:
    case_id: str
    group: str
    title: str
    priority: str
    status: str
    elapsed_ms: int
    error: str | None = None


# ---------------------------------------------------------------------------
# 用例：系统与连接寻址
# ---------------------------------------------------------------------------


@case("SYS-01", "SYS", "healthz 存活检查")
def test_sys_01(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/healthz"), 200)
    check(body.get("status") == "ok", f"healthz 状态异常: {body}")


@case("SYS-02", "SYS", "readyz 就绪检查")
def test_sys_02(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/readyz"), 200)
    check(body.get("status") == "ready", f"readyz 非 ready: {body}")
    for name in (
        "cellId",
        "region",
        "degradeLevel",
        "routingTableVersion",
        "routingCacheAgeSeconds",
    ):
        check(name in body, f"readyz 缺少字段 {name}: {body}")


@case("SYS-03", "SYS", "Prometheus 指标暴露")
def test_sys_03(ctx: Context) -> None:
    response = ctx.client.get("/metrics")
    check(response.status == 200, f"/metrics 期望 200，实际 {response.status}")
    check("text/plain" in response.headers.get("content-type", ""), "metrics 非 text/plain")
    check("routing_table_version" in response.text(), "metrics 缺少 routing_table_version")


@case("SYS-04", "SYS", "连接寻址：重定向后同 Cell 直连", "P1")
def test_sys_04(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    path = f"/v1/connection/address?protocol=mqtt5&deviceId={DEV_CAM_0001}"
    first = expect_status(client.get(path, token=token), 200)
    check(first.get("result") == "redirect", f"首次寻址应为 redirect: {first}")
    endpoint = first.get("endpoint")
    check(bool(endpoint), f"重定向未返回 endpoint: {first}")
    target_cell = "cell-b" if "backend-b" in str(endpoint) else "cell-a"
    second = expect_status(
        client.get(f"{path}&currentCell={target_cell}", token=token), 200
    )
    check(second.get("result") == "connect", f"同 Cell 应为 connect: {second}")
    check(second.get("endpoint") == endpoint, f"端点应与首次一致: {second}")


@case("SYS-05", "SYS", "连接寻址：HTTP/MQTT5 重定向语义", "P1")
def test_sys_05(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    base = f"/v1/connection/address?deviceId={DEV_CAM_0001}"
    probe = expect_status(client.get(f"{base}&protocol=mqtt5", token=token), 200)
    endpoint = str(probe.get("endpoint") or "")
    wrong_cell = "cell-a" if "backend-b" in endpoint else "cell-b"
    http_decision = expect_status(
        client.get(f"{base}&protocol=http&currentCell={wrong_cell}", token=token), 200
    )
    check(http_decision.get("result") == "redirect", f"HTTP 应为 redirect: {http_decision}")
    check(http_decision.get("httpStatus") == 307, f"HTTP 重定向状态应为 307: {http_decision}")
    check(
        bool((http_decision.get("headers") or {}).get("X-Cell-Endpoint")),
        f"缺少 X-Cell-Endpoint: {http_decision}",
    )
    mqtt_decision = expect_status(
        client.get(f"{base}&protocol=mqtt5&currentCell={wrong_cell}", token=token), 200
    )
    check(mqtt_decision.get("result") == "redirect", f"MQTT5 应为 redirect: {mqtt_decision}")
    check(
        mqtt_decision.get("mqttDisconnectCode") == 156,
        f"MQTT5 断开码应为 156: {mqtt_decision}",
    )


# ---------------------------------------------------------------------------
# 用例：认证、鉴权与租户隔离
# ---------------------------------------------------------------------------


@case("AUTH-01", "AUTH", "缺少认证信息返回 AUTH_INVALID_TOKEN")
def test_auth_01(ctx: Context) -> None:
    body = expect_error(ctx.client.get("/v1/vendors"), 401, "AUTH_INVALID_TOKEN")
    check(bool(body.get("requestId")), "错误体缺少 requestId")


@case("AUTH-02", "AUTH", "错误签名 JWT 被拒绝")
def test_auth_02(ctx: Context) -> None:
    forged = make_jwt(
        tenant_id=DEMO_TENANT,
        roles=["platform_admin"],
        secret="wrong-secret",
        issuer=ctx.state.need("issuer"),
        audience=ctx.state.need("audience"),
    )
    expect_error(ctx.client.get("/v1/vendors", token=forged), 401, "AUTH_INVALID_TOKEN")


@case("AUTH-03", "AUTH", "只读角色写操作被 RBAC 拒绝")
def test_auth_03(ctx: Context) -> None:
    response = ctx.client.post(
        "/v1/vendors", {"name": f"E2E-RO-{RUN_ID}"}, token=ctx.tokens["readonly"]
    )
    expect_error(response, 403, "FORBIDDEN")


@case("AUTH-04", "AUTH", "跨租户请求被拒绝")
def test_auth_04(ctx: Context) -> None:
    response = ctx.client.get(
        "/v1/vendors", token=ctx.tokens["pilot_admin"], tenant=DEMO_TENANT
    )
    expect_error(response, 403, "TENANT_MISMATCH")


@case("AUTH-05", "AUTH", "本租户范围访问成功", "P1")
def test_auth_05(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get("/v1/vendors", token=ctx.tokens["tenant_admin"], tenant=DEMO_TENANT),
        200,
    )
    check(body.get("items") is not None, "vendors 响应缺少 items")
    check(
        all(str(item.get("tenantId")) == DEMO_TENANT for item in body["items"]),
        "返回了非本租户的厂商数据",
    )


@case("AUTH-06", "AUTH", "X-Request-Id 透传", "P2")
def test_auth_06(ctx: Context) -> None:
    rid = f"e2e-{RUN_ID}-rid"
    response = ctx.client.get("/healthz", headers={"X-Request-Id": rid})
    expect_status(response, 200)
    check(response.headers.get("x-request-id") == rid, f"未回显 X-Request-Id: {response.headers}")


@case("AUTH-07", "AUTH", "畸形 JWT 返回 401 而非 500", "P1")
def test_auth_07(ctx: Context) -> None:
    good = ctx.tokens["admin"]
    bad_signature = good[:-1] + ("x" if good[-1] != "x" else "y")
    for label, token in (
        ("not-a-jwt", "not-a-jwt"),
        ("bad-segments", "a.b.c"),
        ("bad-signature", bad_signature),
    ):
        body = expect_error(ctx.client.get("/v1/vendors", token=token), 401, "AUTH_INVALID_TOKEN")
        check(bool(body.get("requestId")), f"{label} 错误体缺少 requestId")


@case("AKSK-01", "AKSK", "签发 AK/SK 并一次性返回 SK，列表/详情不回传")
def test_aksk_01(ctx: Context) -> None:
    client = ctx.client
    created = expect_status(
        client.post(
            "/v1/credentials",
            {
                "actor": f"e2e-aksk-{RUN_ID}",
                "description": "e2e lifecycle",
                "expiresInDays": 2,
                "roles": ["readonly"],
                "scopes": [],
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    access_key = created.get("accessKey")
    secret = created.get("secretKey")
    check(bool(access_key) and str(access_key).startswith("AK"), f"accessKey 非法: {created}")
    check(bool(secret), f"创建响应缺少一次性 secretKey: {created}")
    check(created.get("status") == "ACTIVE", f"新凭证状态应为 ACTIVE: {created}")
    check(bool(created.get("expiresAt")), f"缺少 expiresAt: {created}")
    check(created.get("description") == "e2e lifecycle", f"描述未保存: {created}")
    ctx.state.put("akskKey", access_key)
    ctx.state.put("akskSecret", secret)

    listed = expect_status(client.get("/v1/credentials", token=ctx.tokens["admin"]), 200)
    item = next(
        (row for row in listed.get("items", []) if row.get("accessKey") == access_key), {}
    )
    check(bool(item), f"凭证列表缺少新建记录: {listed}")
    check("secretKey" not in item and "secretHash" not in item, "列表不应返回 SK")
    detail = expect_status(
        client.get(f"/v1/credentials/{access_key}", token=ctx.tokens["admin"]), 200
    )
    check(detail.get("accessKey") == access_key, f"详情不符: {detail}")
    check("secretKey" not in detail and "secretHash" not in detail, "详情不应返回 SK")


@case("AKSK-02", "AKSK", "AK/SK 签名请求、错误签名与 nonce 防重放")
def test_aksk_02(ctx: Context) -> None:
    client = ctx.client
    access_key = ctx.state.need("akskKey")
    secret = ctx.state.need("akskSecret")
    headers = aksk_headers(access_key, secret, "GET", "/v1/devices")
    expect_status(client.get("/v1/devices", headers=headers), 200)
    replay = client.get("/v1/devices", headers=headers)
    expect_error(replay, 401, "AUTH_INVALID_TOKEN")
    bad = aksk_headers(access_key, secret, "GET", "/v1/devices")
    bad["X-Signature"] = "0" * 64
    expect_error(client.get("/v1/devices", headers=bad), 401, "AUTH_INVALID_TOKEN")


@case("AKSK-03", "AKSK", "停用后签名失败，启用后恢复", "P1")
def test_aksk_03(ctx: Context) -> None:
    client = ctx.client
    access_key = ctx.state.need("akskKey")
    secret = ctx.state.need("akskSecret")
    disabled = expect_status(
        client.post(
            f"/v1/credentials/{access_key}/disable", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(disabled.get("status") == "DISABLED", f"停用后状态应为 DISABLED: {disabled}")
    expect_error(
        client.get(
            "/v1/devices", headers=aksk_headers(access_key, secret, "GET", "/v1/devices")
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    enabled = expect_status(
        client.post(f"/v1/credentials/{access_key}/enable", token=ctx.tokens["admin"]),
        200,
    )
    check(enabled.get("status") == "ACTIVE", f"启用后状态应为 ACTIVE: {enabled}")
    expect_status(
        client.get(
            "/v1/devices", headers=aksk_headers(access_key, secret, "GET", "/v1/devices")
        ),
        200,
    )


@case("AKSK-04", "AKSK", "轮换签发新 SK，旧 SK 在宽限期内可用")
def test_aksk_04(ctx: Context) -> None:
    client = ctx.client
    access_key = ctx.state.need("akskKey")
    secret = ctx.state.need("akskSecret")
    rotated = expect_status(
        client.post(
            f"/v1/credentials/{access_key}/rotate",
            {"expiresInDays": 2},
            token=ctx.tokens["admin"],
        ),
        201,
    )
    new_key = rotated.get("accessKey")
    new_secret = rotated.get("secretKey")
    check(bool(new_key) and new_key != access_key, f"轮换未生成新 AK: {rotated}")
    check(bool(new_secret), f"轮换响应缺少一次性 SK: {rotated}")
    check(
        rotated.get("previous", {}).get("status") == "ROTATING",
        f"旧凭证应进入 ROTATING: {rotated}",
    )
    expect_status(
        client.get(
            "/v1/devices", headers=aksk_headers(access_key, secret, "GET", "/v1/devices")
        ),
        200,
    )
    expect_status(
        client.get(
            "/v1/devices", headers=aksk_headers(new_key, new_secret, "GET", "/v1/devices")
        ),
        200,
    )
    ctx.state.put("akskRotatedKey", new_key)
    ctx.state.put("akskRotatedSecret", new_secret)


@case("AKSK-05", "AKSK", "吊销凭证后签名立即失败且不可再启用")
def test_aksk_05(ctx: Context) -> None:
    client = ctx.client
    access_key = ctx.state.need("akskKey")
    secret = ctx.state.need("akskSecret")
    rotated_key = ctx.state.need("akskRotatedKey")
    rotated_secret = ctx.state.need("akskRotatedSecret")
    revoked = expect_status(
        client.post(
            f"/v1/credentials/{access_key}/revoke", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(revoked.get("status") == "REVOKED", f"吊销后状态应为 REVOKED: {revoked}")
    expect_error(
        client.get(
            "/v1/devices", headers=aksk_headers(access_key, secret, "GET", "/v1/devices")
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_status(
        client.get(
            "/v1/devices",
            headers=aksk_headers(rotated_key, rotated_secret, "GET", "/v1/devices"),
        ),
        200,
    )
    expect_error(
        client.post(
            f"/v1/credentials/{access_key}/enable", token=ctx.tokens["admin"]
        ),
        409,
        "CREDENTIAL_INVALID_STATE",
    )
    expect_status(
        client.post(
            f"/v1/credentials/{rotated_key}/revoke", token=ctx.tokens["admin"]
        ),
        200,
    )
    expect_error(
        client.get(
            "/v1/devices",
            headers=aksk_headers(rotated_key, rotated_secret, "GET", "/v1/devices"),
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )


@case("AKSK-06", "AKSK", "凭证签发权限与角色提权防护", "P1")
def test_aksk_06(ctx: Context) -> None:
    client = ctx.client
    expect_error(
        client.post(
            "/v1/credentials",
            {"roles": ["readonly"]},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )
    expect_error(
        client.post(
            "/v1/credentials",
            {"roles": ["platform_admin"]},
            token=ctx.tokens["tenant_admin"],
        ),
        403,
        "FORBIDDEN",
    )
    expect_error(
        client.post(
            "/v1/credentials",
            {"roles": ["unknown_role"]},
            token=ctx.tokens["admin"],
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("AKSK-07", "AKSK", "凭证跨租户不可见", "P1")
def test_aksk_07(ctx: Context) -> None:
    access_key = ctx.state.need("akskRotatedKey")
    expect_error(
        ctx.client.get(f"/v1/credentials/{access_key}", token=ctx.tokens["pilot_admin"]),
        404,
        "CREDENTIAL_NOT_FOUND",
    )


@case("AKSK-08", "AKSK", "非法有效期返回 INVALID_ARGUMENT", "P2")
def test_aksk_08(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            "/v1/credentials",
            {"roles": ["readonly"], "expiresInDays": 0},
            token=ctx.tokens["admin"],
        ),
        400,
        "INVALID_ARGUMENT",
    )


# ---------------------------------------------------------------------------
# 用例：设备目录
# ---------------------------------------------------------------------------


@case("CAT-01", "CAT", "创建厂商档案")
def test_cat_01(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/vendors",
            {
                "name": f"E2E 厂商 {RUN_ID}",
                "contact": "e2e",
                "sdkVersion": "9.9.9",
                "licenseTerms": "E2E 测试",
                "protocols": ["MQTT"],
                "compatibility": {"platform": ">=4.2.0"},
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(str(body.get("tenantId")) == DEMO_TENANT, f"tenantId 不符: {body}")
    check(bool(body.get("vendorId")), "缺少 vendorId")
    check(bool(body.get("createdAt")), "缺少 createdAt")
    ctx.state.put("vendorId", body["vendorId"])


@case("CAT-02", "CAT", "厂商列表游标分页", "P1")
def test_cat_02(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    first = expect_status(client.get("/v1/vendors?limit=2", token=token), 200)
    items1 = first.get("items") or []
    check(len(items1) == 2, f"limit=2 应返回 2 条: {first}")
    cursor = first.get("nextCursor")
    check(bool(cursor), f"缺少 nextCursor: {first}")
    second = expect_status(client.get(f"/v1/vendors?limit=2&cursor={cursor}", token=token), 200)
    items2 = second.get("items") or []
    check(len(items2) >= 1, f"第二页为空: {second}")
    ids1 = {item["vendorId"] for item in items1}
    ids2 = {item["vendorId"] for item in items2}
    check(not (ids1 & ids2), "分页出现重复数据")


@case("CAT-03", "CAT", "创建设备型号")
def test_cat_03(ctx: Context) -> None:
    vendor_id = ctx.state.need("vendorId")
    body = expect_status(
        ctx.client.post(
            "/v1/device-models",
            {
                "vendorId": vendor_id,
                "name": f"E2E 型号 {RUN_ID}",
                "deviceType": "camera",
                "protocol": "RTSP",
                "capabilities": ["video", "ptz"],
                "firmwareRange": "1.0.0 - 2.0.0",
                "modelVersion": "1.0.0",
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(str(body.get("vendorId")) == str(vendor_id), f"vendorId 不符: {body}")
    check(bool(body.get("modelId")), "缺少 modelId")
    ctx.state.put("deviceModelId", body["modelId"])


@case("CAT-04", "CAT", "按厂商查询型号", "P1")
def test_cat_04(ctx: Context) -> None:
    vendor_id = ctx.state.need("vendorId")
    model_id = ctx.state.need("deviceModelId")
    body = expect_status(
        ctx.client.get(f"/v1/device-models?vendorId={vendor_id}", token=ctx.tokens["admin"]), 200
    )
    ids = {str(item.get("modelId")) for item in body.get("items") or []}
    check(str(model_id) in ids, f"型号列表未包含新建型号: {body}")


@case("CAT-05", "CAT", "创建设备并落 REGISTERED")
def test_cat_05(ctx: Context) -> None:
    payload = {
        "deviceId": str(uuid.uuid4()),
        "deviceKey": f"e2e-dev-{RUN_ID}",
        "driverId": DRIVER_ONVIF,
        "modelId": ctx.state.need("deviceModelId"),
        "firmwareVersion": "1.4.0",
        "installLocation": "E2E 初始位置",
        "ip": "10.99.0.11",
        "contact": "e2e",
        "labels": {"env": "e2e"},
    }
    ctx.state.put("deviceCreatePayload", payload)
    body = expect_status(
        ctx.client.post("/v1/devices", payload, token=ctx.tokens["admin"]), 201
    )
    check(body.get("status") == "REGISTERED", f"新设备状态应为 REGISTERED: {body}")
    check(str(body.get("tenantId")) == DEMO_TENANT, f"tenantId 不符: {body}")
    check(bool(body.get("cellId")), f"缺少 cellId: {body}")
    check(isinstance(body.get("epoch"), int), f"epoch 应为整数: {body}")
    check(body.get("deviceKey") == payload["deviceKey"], f"deviceKey 不符: {body}")
    check(body.get("ip") == payload["ip"], f"ip 不符: {body}")
    ctx.state.put("deviceId", body["deviceId"])
    ctx.state.put("deviceEpoch", body["epoch"])
    ctx.cleanup_devices.append(body["deviceId"])


@case("CAT-06", "CAT", "同 deviceId 同参数创建幂等")
def test_cat_06(ctx: Context) -> None:
    payload = ctx.state.need("deviceCreatePayload")
    device_id = ctx.state.need("deviceId")
    body = expect_status(
        ctx.client.post("/v1/devices", payload, token=ctx.tokens["admin"]), 200
    )
    check(str(body.get("deviceId")) == str(device_id), f"幂等返回的 deviceId 不一致: {body}")


@case("CAT-07", "CAT", "复用 deviceKey 返回 DEV_DUPLICATE")
def test_cat_07(ctx: Context) -> None:
    payload = dict(ctx.state.need("deviceCreatePayload"))
    payload["deviceId"] = str(uuid.uuid4())
    expect_error(
        ctx.client.post("/v1/devices", payload, token=ctx.tokens["admin"]),
        409,
        "DEV_DUPLICATE",
    )


@case("CAT-08", "CAT", "查询设备详情", "P1")
def test_cat_08(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    body = expect_status(
        ctx.client.get(f"/v1/devices/{device_id}", token=ctx.tokens["admin"]), 200
    )
    check(str(body.get("deviceId")) == str(device_id), f"deviceId 不符: {body}")
    check(body.get("deviceKey") == f"e2e-dev-{RUN_ID}", f"deviceKey 不符: {body}")


@case("CAT-09", "CAT", "PATCH 设备（If-Match 当前 epoch）", "P1")
def test_cat_09(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    epoch = ctx.state.need("deviceEpoch")
    body = expect_status(
        ctx.client.patch(
            f"/v1/devices/{device_id}",
            {"installLocation": "E2E 更新位置"},
            token=ctx.tokens["admin"],
            headers={"If-Match": str(epoch)},
        ),
        200,
    )
    check(body.get("installLocation") == "E2E 更新位置", f"更新未生效: {body}")


@case("CAT-10", "CAT", "旧 epoch 写入返回 CELL_STALE_EPOCH")
def test_cat_10(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    epoch = int(ctx.state.need("deviceEpoch"))
    stale = epoch - 1 if epoch > 0 else -1
    expect_error(
        ctx.client.patch(
            f"/v1/devices/{device_id}",
            {"installLocation": "E2E 过期写入"},
            token=ctx.tokens["admin"],
            headers={"If-Match": str(stale)},
        ),
        409,
        "CELL_STALE_EPOCH",
    )


@case("CAT-11", "CAT", "非法 If-Match 返回 INVALID_ARGUMENT", "P2")
def test_cat_11(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    expect_error(
        ctx.client.patch(
            f"/v1/devices/{device_id}",
            {"installLocation": "E2E 非法 If-Match"},
            token=ctx.tokens["admin"],
            headers={"If-Match": "not-a-number"},
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("CAT-12", "CAT", "设备标签新增与查询", "P1")
def test_cat_12(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    added_response = ctx.client.post(
        f"/v1/devices/{device_id}/tags",
        {"key": "e2e", "value": RUN_ID},
        token=ctx.tokens["admin"],
    )
    check(added_response.status == 200, f"新增标签期望 200，实际 {added_response.status}")
    added = added_response.json
    check(isinstance(added, list), f"标签响应应为数组: {added}")
    check(
        any(item.get("key") == "e2e" and item.get("value") == RUN_ID for item in added),
        f"新增标签未回显: {added}",
    )
    listed_response = ctx.client.get(
        f"/v1/devices/{device_id}/tags", token=ctx.tokens["admin"]
    )
    check(listed_response.status == 200, f"标签查询期望 200，实际 {listed_response.status}")
    listed = listed_response.json
    check(
        isinstance(listed, list) and any(item.get("key") == "e2e" for item in listed),
        f"标签查询未包含新增标签: {listed}",
    )


@case("CAT-13", "CAT", "设备版本信息查询", "P1")
def test_cat_13(ctx: Context) -> None:
    device_id = ctx.state.need("deviceId")
    body = expect_status(
        ctx.client.get(f"/v1/devices/{device_id}/versions", token=ctx.tokens["admin"]), 200
    )
    check(str(body.get("deviceId")) == str(device_id), f"deviceId 不符: {body}")
    for name in ("driverVersion", "modelVersion", "mappingVersion", "firmwareVersion"):
        check(name in body, f"版本响应缺少 {name}: {body}")


@case("CAT-14", "CAT", "设备替换与资产历史保留", "P1")
def test_cat_14(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    created = expect_status(
        client.post(
            "/v1/devices",
            {
                "deviceId": str(uuid.uuid4()),
                "deviceKey": f"e2e-replace-{RUN_ID}",
                "driverId": DRIVER_ONVIF,
                "modelId": ctx.state.need("deviceModelId"),
                "installLocation": "替换前位置",
            },
            token=token,
        ),
        201,
    )
    old_id = str(created["deviceId"])
    ctx.cleanup_devices.append(old_id)
    body = expect_status(
        client.post(f"/v1/devices/{old_id}/replace", {"reason": "e2e replace"}, token=token), 200
    )
    new_id = str((body.get("new") or {}).get("deviceId"))
    check(bool(new_id) and new_id != old_id, f"替换未生成新设备: {body}")
    ctx.cleanup_devices.append(new_id)
    old_after = expect_status(client.get(f"/v1/devices/{old_id}", token=token), 200)
    new_after = expect_status(client.get(f"/v1/devices/{new_id}", token=token), 200)
    check(old_after.get("status") == "RETIRED", f"旧设备应为 RETIRED: {old_after}")
    check(new_after.get("status") == "REGISTERED", f"新设备应为 REGISTERED: {new_after}")


@case("CAT-15", "CAT", "批量导入逐行校验")
def test_cat_15(ctx: Context) -> None:
    model_id = ctx.state.need("deviceModelId")
    good_id = str(uuid.uuid4())
    key = f"e2e-import-{RUN_ID}"
    rows = [
        {
            "deviceId": good_id,
            "deviceKey": key,
            "driverId": DRIVER_ONVIF,
            "modelId": model_id,
            "installLocation": "导入位置",
        },
        {
            "deviceId": str(uuid.uuid4()),
            "deviceKey": key,
            "driverId": DRIVER_ONVIF,
            "modelId": model_id,
        },
    ]
    body = expect_status(
        ctx.client.post("/v1/devices/import", {"rows": rows}, token=ctx.tokens["admin"]), 200
    )
    check(body.get("total") == 2, f"total 应为 2: {body}")
    check(body.get("accepted") == 1, f"accepted 应为 1: {body}")
    check(body.get("rejected") == 1, f"rejected 应为 1: {body}")
    check(body.get("status") == "COMPLETED", f"导入状态应为 COMPLETED: {body}")
    failures = body.get("failures") or []
    check(len(failures) == 1, f"失败明细应为 1 条: {body}")
    check(failures[0].get("row") == 1, f"失败行号应为 1: {failures}")
    check(failures[0].get("code") == "DEV_DUPLICATE", f"失败码应为 DEV_DUPLICATE: {failures}")
    ctx.cleanup_devices.append(good_id)


@case("CAT-16", "CAT", "异步导出设备任务", "P1")
def test_cat_16(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    now = utc_now()
    created = expect_status(
        ctx.client.post(
            "/v1/exports",
            {
                "dataType": "devices",
                "format": "json",
                "fromTime": iso_z(now - timedelta(days=1)),
                "toTime": iso_z(now),
                "deviceIds": [],
            },
            token=token,
        ),
        201,
    )
    task_id = created.get("taskId")
    check(bool(task_id), f"缺少 taskId: {created}")
    final = poll_task(ctx.client, f"/v1/exports/{task_id}", token)
    check(final.get("status") == "COMPLETED", f"导出任务未完成: {final}")
    check(int(final.get("rowCount") or 0) > 0, f"导出行数应大于 0: {final}")
    check(bool(final.get("downloadUrl")), f"缺少 downloadUrl: {final}")


@case("CAT-17", "CAT", "设备列表分页与状态过滤", "P1")
def test_cat_17(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    page = expect_status(client.get("/v1/devices?limit=3", token=token), 200)
    check(len(page.get("items") or []) == 3, f"limit=3 应返回 3 条: {page}")
    check(bool(page.get("nextCursor")), f"缺少 nextCursor: {page}")
    filtered = expect_status(
        client.get("/v1/devices?status=REGISTERED&limit=5", token=token), 200
    )
    items = filtered.get("items") or []
    check(len(items) > 0, f"REGISTERED 过滤结果为空: {filtered}")
    check(
        all(item.get("status") == "REGISTERED" for item in items),
        "过滤结果包含非 REGISTERED 设备",
    )


@case("CAT-18", "CAT", "设备软删除与重复删除")
def test_cat_18(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    created = expect_status(
        client.post(
            "/v1/devices",
            {
                "deviceId": str(uuid.uuid4()),
                "deviceKey": f"e2e-delete-{RUN_ID}",
                "driverId": DRIVER_ONVIF,
                "modelId": ctx.state.need("deviceModelId"),
            },
            token=token,
        ),
        201,
    )
    device_id = str(created["deviceId"])
    deleted = expect_status(client.delete(f"/v1/devices/{device_id}", token=token), 200)
    check(deleted.get("status") == "RETIRED", f"删除响应应为 RETIRED: {deleted}")
    expect_error(client.get(f"/v1/devices/{device_id}", token=token), 404, "DEV_NOT_FOUND")
    expect_error(client.delete(f"/v1/devices/{device_id}", token=token), 404, "DEV_NOT_FOUND")


@case("CAT-19", "CAT", "设备激活与幂等")
def test_cat_19(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    created = expect_status(
        client.post(
            "/v1/devices",
            {
                "deviceId": str(uuid.uuid4()),
                "deviceKey": f"e2e-lifecycle-{RUN_ID}",
                "driverId": DRIVER_ONVIF,
                "modelId": ctx.state.need("deviceModelId"),
            },
            token=token,
        ),
        201,
    )
    device_id = str(created["deviceId"])
    ctx.cleanup_devices.append(device_id)
    activated = expect_status(
        client.post(f"/v1/devices/{device_id}/activate", token=token), 200
    )
    check(activated.get("status") == "ACTIVE", f"激活后状态应为 ACTIVE: {activated}")
    check(bool(activated.get("activatedAt")), f"缺少 activatedAt: {activated}")
    again = expect_status(
        client.post(f"/v1/devices/{device_id}/activate", token=token), 200
    )
    check(again.get("status") == "ACTIVE", f"重复激活应保持 ACTIVE: {again}")
    ctx.state.put("lifecycleDeviceId", device_id)
    ctx.state.put("lifecycleCellId", created.get("cellId"))


@case("CAT-20", "CAT", "设备心跳与退役拒绝")
def test_cat_20(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    body = expect_status(
        client.post(f"/v1/devices/{device_id}/heartbeat", token=token), 200
    )
    check(body.get("status") == "ACTIVE", f"心跳后状态应为 ACTIVE: {body}")
    check(bool(body.get("lastHeartbeatAt")), f"缺少 lastHeartbeatAt: {body}")
    check(
        int(body.get("heartbeatIntervalS") or 0) > 0,
        f"心跳周期非法: {body}",
    )
    expect_error(
        client.post(f"/v1/devices/{DEV_TH_0004_RETIRED}/heartbeat", token=token),
        409,
        "DEV_INVALID_STATE",
    )


# ---------------------------------------------------------------------------
# 用例：物模型与映射
# ---------------------------------------------------------------------------


def model_payload() -> dict[str, Any]:
    return {
        "modelId": f"e2e.model.{RUN_ID}",
        "productKey": f"e2e{RUN_ID.replace('-', '')[:12]}",
        "modelVersion": "1.0.0",
        "schemaVersion": "1.0.0",
        "properties": [
            {
                "key": "temperature",
                "name": "温度",
                "type": "float",
                "unit": "C",
                "min": -40,
                "max": 100,
                "access": "r",
            },
            {
                "key": "mode",
                "name": "模式",
                "type": "enum",
                "enum": {"0": "normal", "1": "boost"},
                "access": "rw",
            },
        ],
        "events": [
            {
                "key": "overheat",
                "name": "过热",
                "level": "critical",
                "dedupeWindowSec": 300,
                "suppressExpr": "false",
            }
        ],
        "services": [
            {
                "key": "calibrate",
                "name": "校准",
                "timeoutMs": 10000,
                "idempotency": "optional",
                "asyncReply": True,
            }
        ],
    }


@case("GOV-01", "GOV", "创建物模型 1.0.0")
def test_gov_01(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post("/v1/models", model_payload(), token=ctx.tokens["admin"]), 201
    )
    check(body.get("status") == "DRAFT", f"新模型状态应为 DRAFT: {body}")
    check(str(body.get("tenantId")) == DEMO_TENANT, f"tenantId 不符: {body}")
    check(bool(body.get("definitionId")), "缺少 definitionId")
    ctx.state.put("modelDefinitionId", body["definitionId"])
    ctx.state.put("modelId", body["modelId"])


@case("GOV-02", "GOV", "模型版本不可变")
def test_gov_02(ctx: Context) -> None:
    expect_error(
        ctx.client.post("/v1/models", model_payload(), token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )


@case("GOV-03", "GOV", "同 major 删除属性被拒绝")
def test_gov_03(ctx: Context) -> None:
    payload = model_payload()
    payload["modelVersion"] = "1.1.0"
    payload["properties"] = [payload["properties"][1]]  # 删除 temperature
    body = expect_error(
        ctx.client.post("/v1/models", payload, token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )
    violations = (body.get("details") or {}).get("violations") or []
    check(
        any(item.get("kind") == "property.removed" for item in violations),
        f"violations 未包含 property.removed: {violations}",
    )


@case("GOV-04", "GOV", "发布前样本回放失败", "P1")
def test_gov_04(ctx: Context) -> None:
    definition_id = ctx.state.need("modelDefinitionId")
    expect_error(
        ctx.client.post(
            f"/v1/models/{ctx.state.need('modelId')}/publish",
            {"definitionId": definition_id, "sample": {"temperature": 200}},
            token=ctx.tokens["admin"],
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )


@case("GOV-05", "GOV", "发布物模型")
def test_gov_05(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/models/{ctx.state.need('modelId')}/publish",
            {"definitionId": ctx.state.need("modelDefinitionId"), "sample": {"temperature": 25.5}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("status") == "PUBLISHED", f"发布后状态应为 PUBLISHED: {body}")


@case("GOV-06", "GOV", "模型详情与版本列表", "P1")
def test_gov_06(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    model_id = ctx.state.need("modelId")
    detail = expect_status(client.get(f"/v1/models/{model_id}", token=token), 200)
    check(detail.get("status") == "PUBLISHED", f"详情未返回已发布版本: {detail}")
    versions = expect_status(client.get(f"/v1/models/{model_id}/versions", token=token), 200)
    check(len(versions.get("items") or []) >= 1, f"版本列表为空: {versions}")


@case("GOV-07", "GOV", "创建映射")
def test_gov_07(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/mappings",
            {
                "mappingKey": f"e2e-mapping-{RUN_ID}",
                "mappingVersion": "1.0.0",
                "modelId": ctx.state.need("modelId"),
                "scope": {"type": "model", "modelId": ctx.state.need("modelId")},
                "rules": [
                    {"source": "$.temperature", "target": "temperature"},
                    {"source": "$.mode", "target": "mode"},
                ],
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(body.get("status") == "ACTIVE", f"映射状态应为 ACTIVE: {body}")
    check(len(body.get("rules") or []) == 2, f"规则未完整回显: {body}")
    ctx.state.put("mappingId", body["mappingId"])
    ctx.state.put("mappingKey", body["mappingKey"])


@case("GOV-08", "GOV", "映射校验通过", "P1")
def test_gov_08(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/mappings/{ctx.state.need('mappingId')}/validate", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(body.get("valid") is True, f"映射校验应通过: {body}")
    check(bool(body.get("targets")), f"targets 为空: {body}")


@case("GOV-09", "GOV", "内联映射校验发现未知 target", "P1")
def test_gov_09(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/mappings/validate",
            {
                "mapping": {
                    "mappingKey": f"e2e-invalid-{RUN_ID}",
                    "mappingVersion": "1.0.0",
                    "modelId": ctx.state.need("modelId"),
                    "scope": {"type": "model", "modelId": ctx.state.need("modelId")},
                    "rules": [{"source": "$.x", "target": "unknown_field"}],
                }
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("valid") is False, f"应判定为无效: {body}")
    codes = {item.get("code") for item in body.get("errors") or []}
    check("MAP_RULE_MISSING" in codes, f"未返回 MAP_RULE_MISSING: {body}")


@case("GOV-10", "GOV", "映射同版本更新冲突")
def test_gov_10(ctx: Context) -> None:
    payload = {
        "mappingId": ctx.state.need("mappingId"),
        "mappingKey": ctx.state.need("mappingKey"),
        "mappingVersion": "1.0.0",
        "modelId": ctx.state.need("modelId"),
        "scope": {"type": "model", "modelId": ctx.state.need("modelId")},
        "rules": [{"source": "$.temperature", "target": "temperature"}],
    }
    expect_error(
        ctx.client.put(
            f"/v1/mappings/{ctx.state.need('mappingId')}", payload, token=ctx.tokens["admin"]
        ),
        409,
        "MAPPING_CONFLICT",
    )


@case("GOV-11", "GOV", "激活映射不可删除")
def test_gov_11(ctx: Context) -> None:
    expect_error(
        ctx.client.delete(
            f"/v1/mappings/{ctx.state.need('mappingId')}", token=ctx.tokens["admin"]
        ),
        409,
        "MAPPING_CONFLICT",
    )


# ---------------------------------------------------------------------------
# 用例：驱动框架
# ---------------------------------------------------------------------------


def driver_manifest(version: str) -> dict[str, Any]:
    return {
        "driverId": f"e2e-driver-{RUN_ID}",
        "version": version,
        "protocol": "MQTT",
        "entrypoint": "/opt/e2e/main",
        "runtime": "oci://registry.local/iov/e2e:1.0.0",
        "ipcVersion": "1.0",
        "resources": {"cpu": "0.5", "memory": "512Mi"},
        "network": {"allow": ["10.20.0.0/24:1883"]},
        "deviceAccess": {"serial": [], "usb": []},
        "compatibility": {"platform": ">=4.2.0", "models": []},
    }


@case("DRV-01", "DRV", "注册签名正确的驱动 manifest")
def test_drv_01(ctx: Context) -> None:
    manifest = sign_manifest(driver_manifest("1.0.0"), ctx.driver_signing_key)
    body = expect_status(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]), 201
    )
    check(body.get("currentVersion") == "1.0.0", f"当前版本应为 1.0.0: {body}")
    check(len(body.get("versions") or []) == 1, f"版本列表应含 1 项: {body}")
    ctx.state.put("driverId", body["driverId"])


@case("DRV-02", "DRV", "驱动版本不可变")
def test_drv_02(ctx: Context) -> None:
    manifest = sign_manifest(driver_manifest("1.0.0"), ctx.driver_signing_key)
    expect_error(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]),
        400,
        "DRV_UNSUPPORTED",
    )


@case("DRV-03", "DRV", "manifest 签名不匹配")
def test_drv_03(ctx: Context) -> None:
    manifest = driver_manifest("1.0.0")
    manifest["signature"] = {"alg": "hmac-sha256", "value": "deadbeef"}
    expect_error(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]),
        400,
        "DRV_SIGNATURE_INVALID",
    )


@case("DRV-04", "DRV", "未配置验证器的签名算法显式失败", "P1")
def test_drv_04(ctx: Context) -> None:
    manifest = driver_manifest("1.0.0")
    manifest["signature"] = {"alg": "cosign", "value": "sig"}
    expect_error(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]),
        400,
        "DRV_UNSUPPORTED",
    )


@case("DRV-05", "DRV", "注册驱动新版本", "P1")
def test_drv_05(ctx: Context) -> None:
    manifest = sign_manifest(driver_manifest("1.1.0"), ctx.driver_signing_key)
    body = expect_status(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]), 201
    )
    versions = {item.get("version") for item in body.get("versions") or []}
    check({"1.0.0", "1.1.0"}.issubset(versions), f"版本列表不完整: {versions}")


@case("DRV-06", "DRV", "驱动灰度升级", "P1")
def test_drv_06(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/drivers/{ctx.state.need('driverId')}/upgrade",
            {"version": "1.1.0", "percent": 10},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("currentVersion") == "1.1.0", f"升级后版本应为 1.1.0: {body}")


@case("DRV-07", "DRV", "驱动回滚", "P1")
def test_drv_07(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/drivers/{ctx.state.need('driverId')}/rollback", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(body.get("currentVersion") == "1.0.0", f"回滚后版本应为 1.0.0: {body}")


@case("DRV-08", "DRV", "升级到不存在版本", "P1")
def test_drv_08(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            f"/v1/drivers/{ctx.state.need('driverId')}/upgrade",
            {"version": "9.9.9", "percent": 100},
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )


def runtime_driver_manifest(version: str = "1.0.0") -> dict[str, Any]:
    """本地 compose 以 process 后端运行，entrypoint 指向挂载的测试夹具。"""
    return {
        "driverId": f"e2e-rt-driver-{RUN_ID}",
        "version": version,
        "protocol": "MOCK",
        "entrypoint": "echo_driver.py",
        "runtime": "oci://registry.local/iov/e2e-runtime:1.0.0",
        "ipcVersion": "1.0",
        "resources": {"cpu": "0.5", "memory": "512Mi"},
        "network": {"allow": []},
        "deviceAccess": {"serial": [], "usb": []},
        "compatibility": {"platform": ">=4.2.0", "models": []},
    }


def wait_instance(
    client: Client,
    instance_id: str,
    token: str,
    *,
    states: set[str],
    min_restarts: int = 0,
    timeout_s: float = 30.0,
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout_s
    last: dict[str, Any] = {}
    while time.monotonic() < deadline:
        last = expect_status(
            client.get(f"/v1/driver-instances/{instance_id}", token=token), 200
        )
        if last.get("state") in states and int(last.get("restartCount", 0)) >= min_restarts:
            return last
        time.sleep(0.5)
    raise CaseError(
        f"实例 {instance_id} 未在 {timeout_s}s 内进入 {sorted(states)}，最后状态: "
        f"{json.dumps(last, ensure_ascii=False)}"
    )


def wait_device_status(
    client: Client, device_id: str, token: str, *, status: str, timeout_s: float = 20.0
) -> str:
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        body = expect_status(client.get(f"/v1/devices/{device_id}", token=token), 200)
        last = str(body.get("status") or "")
        if last == status:
            return last
        time.sleep(0.5)
    return last


def wait_device_event(
    client: Client,
    device_id: str,
    token: str,
    *,
    event_key: str,
    timeout_s: float = 20.0,
) -> dict[str, Any] | None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        body = expect_status(
            client.get(
                f"/v1/devices/{device_id}/events?eventType=telemetry&limit=50", token=token
            ),
            200,
        )
        for item in body.get("items") or []:
            if str(item.get("eventKey")) == event_key:
                return item
        time.sleep(0.5)
    return None


def wait_device_alarm(
    client: Client,
    device_id: str,
    token: str,
    *,
    code: str,
    state: str,
    timeout_s: float = 20.0,
) -> str:
    deadline = time.monotonic() + timeout_s
    last = ""
    while time.monotonic() < deadline:
        body = expect_status(
            client.get(f"/v1/alarms?deviceId={device_id}&limit=50", token=token), 200
        )
        matched = [item for item in body.get("items") or [] if str(item.get("code")) == code]
        if matched:
            last = str(matched[0].get("state") or "")
            if last == state:
                return last
        time.sleep(0.5)
    return last


@case("DRV-09", "DRV", "启动驱动沙箱实例并完成 IPC 握手", "P0")
def test_drv_09(ctx: Context) -> None:
    manifest = sign_manifest(runtime_driver_manifest(), ctx.driver_signing_key)
    registered = expect_status(
        ctx.client.post("/v1/drivers", manifest, token=ctx.tokens["admin"]), 201
    )
    driver_id = registered["driverId"]
    ctx.state.put("runtimeDriverId", driver_id)

    body = expect_status(
        ctx.client.post(
            f"/v1/drivers/{driver_id}/instances",
            {"version": "1.0.0", "config": {"version": "1"}, "credential": "short-lived"},
            token=ctx.tokens["admin"],
        ),
        201,
    )
    instance_id = body["instanceId"]
    ctx.state.put("runtimeInstanceId", instance_id)
    check(body.get("state") == "RUNNING", f"实例应进入 RUNNING: {body}")
    check(body.get("driverId") == driver_id, f"实例 driverId 不一致: {body}")
    check(bool(body.get("ipcSocket")), f"实例应记录 IPC socket: {body}")
    check(bool(body.get("containerId")), f"实例应持久化 container_id: {body}")
    ctx.state.put("runtimeContainerId", body.get("containerId"))

    info = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "info", "params": {}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    result = info.get("result") or {}
    check(result.get("protocol") == "mock", f"IPC info 结果异常: {info}")


@case("DRV-10", "DRV", "健康采集与实例查询、重复启动保护", "P0")
def test_drv_10(ctx: Context) -> None:
    driver_id = ctx.state.need("runtimeDriverId")
    instance_id = ctx.state.need("runtimeInstanceId")

    health = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "health", "params": {}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        (health.get("result") or {}).get("configVersion") == "1",
        f"init 注入的配置未生效: {health}",
    )

    detail = expect_status(
        ctx.client.get(
            f"/v1/driver-instances/{instance_id}/health", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(detail.get("circuitState") == "CLOSED", f"初始熔断状态应为 CLOSED: {detail}")
    last_health = detail.get("lastHealth") or {}
    for key in ("cpuPercent", "memoryMb", "restarts"):
        check(key in last_health, f"健康快照缺少 {key}: {detail}")
    check(bool(detail.get("history")), f"健康历史不应为空: {detail}")

    instance = expect_status(
        ctx.client.get(f"/v1/driver-instances/{instance_id}", token=ctx.tokens["admin"]),
        200,
    )
    check(
        bool(instance.get("containerId"))
        and instance.get("containerId") == ctx.state.need("runtimeContainerId"),
        f"container_id 未持久化或回读不一致: {instance.get('containerId')}",
    )

    listed = expect_status(
        ctx.client.get(f"/v1/drivers/{driver_id}/instances", token=ctx.tokens["admin"]),
        200,
    )
    check(
        any(item.get("instanceId") == instance_id for item in listed.get("items", [])),
        f"实例列表未包含当前实例: {listed}",
    )

    expect_error(
        ctx.client.post(
            f"/v1/drivers/{driver_id}/instances",
            {"version": "1.0.0"},
            token=ctx.tokens["admin"],
        ),
        500,
        "DRV_LOAD_FAILED",
    )


@case("DRV-11", "DRV", "双向 IPC 调用与协议方法校验", "P0")
def test_drv_11(ctx: Context) -> None:
    instance_id = ctx.state.need("runtimeInstanceId")
    collected = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "collect", "params": {"deviceId": "dev-th-0001", "keys": []}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    points = collected.get("result") or []
    check(len(points) == 2, f"collect 应返回 2 个点位: {collected}")

    configured = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "on_config", "params": {"version": "2"}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        (configured.get("result") or {}).get("ok") is True,
        f"on_config 热更新失败: {configured}",
    )

    expect_error(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "drop_tables", "params": {}},
            token=ctx.tokens["admin"],
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("DRV-12", "DRV", "主动重启后重新注入配置", "P1")
def test_drv_12(ctx: Context) -> None:
    instance_id = ctx.state.need("runtimeInstanceId")
    restarted = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/restart", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(
        restarted.get("state") in ("RESTARTING", "RUNNING"),
        f"重启后应进入 RESTARTING/RUNNING: {restarted}",
    )
    wait_instance(
        ctx.client, instance_id, ctx.tokens["admin"], states={"RUNNING"}, timeout_s=30
    )
    health = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "health", "params": {}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        (health.get("result") or {}).get("configVersion") == "1",
        f"重启后配置未重新注入: {health}",
    )


@case("DRV-17", "DRV", "驱动订阅与主动事件推送端到端", "P0")
def test_drv_17(ctx: Context) -> None:
    driver_id = ctx.state.need("runtimeDriverId")
    instance_id = ctx.state.need("runtimeInstanceId")
    token = ctx.tokens["admin"]
    instance = expect_status(
        ctx.client.get(f"/v1/driver-instances/{instance_id}", token=token), 200
    )
    instance_cell = str(instance.get("cellId") or "")
    # 设备按 Cell 分片：实例只采集本 Cell 设备，需选中落在同一 Cell 的设备。
    created: dict[str, Any] = {}
    device_id = ""
    for attempt in range(8):
        created = expect_status(
            ctx.client.post(
                "/v1/devices",
                {
                    "deviceId": str(uuid.uuid4()),
                    "deviceKey": f"e2e-rt-device-{RUN_ID}-{attempt}",
                    "driverId": driver_id,
                    "modelId": ctx.state.need("deviceModelId"),
                },
                token=token,
            ),
            201,
        )
        device_id = str(created["deviceId"])
        ctx.cleanup_devices.append(device_id)
        if str(created.get("cellId") or "") == instance_cell:
            break
    check(
        bool(device_id) and str(created.get("cellId") or "") == instance_cell,
        f"未创建同 Cell 驱动设备: instanceCell={instance_cell} "
        f"deviceCell={created.get('cellId')}",
    )
    ctx.state.put("runtimeDeviceId", device_id)
    activated = expect_status(
        ctx.client.post(f"/v1/devices/{device_id}/activate", token=token), 200
    )
    check(activated.get("status") == "ACTIVE", f"驱动设备激活失败: {activated}")

    subscribed = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/subscriptions",
            {"deviceId": device_id, "eventTypes": ["telemetry"]},
            token=token,
        ),
        201,
    )
    check(
        subscribed.get("deviceId") == device_id,
        f"订阅响应 deviceId 不一致: {subscribed}",
    )
    event = wait_device_event(ctx.client, device_id, token, event_key="driver.subscribed")
    check(event is not None, "驱动订阅后主动推送的 event 帧未按 device 落库")
    check(
        (event.get("payload") or {}).get("temperature") == 31.5,
        f"驱动事件载荷不一致: {event}",
    )


@case("DRV-18", "DRV", "周期采集调度与配置热推送", "P0")
def test_drv_18(ctx: Context) -> None:
    instance_id = ctx.state.need("runtimeInstanceId")
    device_id = ctx.state.need("runtimeDeviceId")
    token = ctx.tokens["admin"]
    pushed = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/config",
            {"config": {"version": "2", "collectionInterval": 0.5}},
            token=token,
        ),
        200,
    )
    check(
        pushed.get("collectionIntervalS") == 0.5,
        f"配置推送后采集周期未生效: {pushed}",
    )
    check((pushed.get("result") or {}).get("ok") is True, f"on_config 推送失败: {pushed}")
    health = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "health", "params": {}},
            token=token,
        ),
        200,
    )
    check(
        (health.get("result") or {}).get("configVersion") == "2",
        f"配置变更未推送到驱动: {health}",
    )
    collected = wait_device_event(ctx.client, device_id, token, event_key="collect")
    check(collected is not None, "未按 collection_interval 周期采集并落库")
    payload = collected.get("payload") or {}
    check(
        "temperature" in payload and "humidity" in payload,
        f"周期采集载荷不完整: {collected}",
    )


@case("DRV-13", "DRV", "异常退出自动拉起并记录崩溃事件", "P0")
def test_drv_13(ctx: Context) -> None:
    instance_id = ctx.state.need("runtimeInstanceId")
    before = expect_status(
        ctx.client.get(f"/v1/driver-instances/{instance_id}", token=ctx.tokens["admin"]),
        200,
    )
    restarts = int(before.get("restartCount", 0))

    expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "dispose", "params": {}},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    after = wait_instance(
        ctx.client,
        instance_id,
        ctx.tokens["admin"],
        states={"RUNNING"},
        min_restarts=restarts + 1,
        timeout_s=30,
    )
    check(
        int(after.get("restartCount", 0)) > restarts,
        f"异常退出后重启计数未增加: {after}",
    )
    detail = expect_status(
        ctx.client.get(
            f"/v1/driver-instances/{instance_id}/health", token=ctx.tokens["admin"]
        ),
        200,
    )
    states = {item.get("state") for item in detail.get("history", [])}
    check("CRASHED" in states, f"健康历史缺少崩溃记录: {states}")


@case("DRV-14", "DRV", "连续崩溃触发熔断并停止实例", "P0")
def test_drv_14(ctx: Context) -> None:
    instance_id = ctx.state.need("runtimeInstanceId")
    for _ in range(5):
        before = expect_status(
            ctx.client.get(
                f"/v1/driver-instances/{instance_id}", token=ctx.tokens["admin"]
            ),
            200,
        )
        restarts = int(before.get("restartCount", 0))
        expect_status(
            ctx.client.post(
                f"/v1/driver-instances/{instance_id}/invoke",
                {"method": "dispose", "params": {}},
                token=ctx.tokens["admin"],
            ),
            200,
        )
        deadline = time.monotonic() + 30
        current: dict[str, Any] = {}
        while time.monotonic() < deadline:
            current = expect_status(
                ctx.client.get(
                    f"/v1/driver-instances/{instance_id}", token=ctx.tokens["admin"]
                ),
                200,
            )
            if current.get("state") == "OPEN":
                break
            if current.get("state") == "RUNNING" and int(
                current.get("restartCount", 0)
            ) > restarts:
                break
            time.sleep(0.5)
        if current.get("state") == "OPEN":
            break
    opened = wait_instance(
        ctx.client,
        instance_id,
        ctx.tokens["admin"],
        states={"OPEN"},
        timeout_s=30,
    )
    check(opened.get("state") == "OPEN", f"连续崩溃后应熔断: {opened}")
    health = expect_status(
        ctx.client.get(
            f"/v1/driver-instances/{instance_id}/health", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(health.get("circuitState") == "OPEN", f"熔断状态未上报: {health}")

    device_id = ctx.state.maybe("runtimeDeviceId")
    if device_id:
        degraded = wait_device_status(
            ctx.client, device_id, ctx.tokens["admin"], status="DEGRADED"
        )
        check(degraded == "DEGRADED", f"熔断未经 lifecycle 投影设备 DEGRADED: {degraded}")
        alarm_state = wait_device_alarm(
            ctx.client,
            device_id,
            ctx.tokens["admin"],
            code="driver.circuit_open",
            state="ACTIVE",
        )
        check(alarm_state == "ACTIVE", f"熔断告警未进入告警通道: {alarm_state}")

    expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/restart", token=ctx.tokens["admin"]
        ),
        200,
    )
    wait_instance(
        ctx.client, instance_id, ctx.tokens["admin"], states={"RUNNING"}, timeout_s=40
    )
    if device_id:
        recovered = wait_device_status(
            ctx.client, device_id, ctx.tokens["admin"], status="ACTIVE"
        )
        check(recovered == "ACTIVE", f"熔断恢复后设备未回切 ACTIVE: {recovered}")
        cleared = wait_device_alarm(
            ctx.client,
            device_id,
            ctx.tokens["admin"],
            code="driver.circuit_open",
            state="CLEARED",
        )
        check(cleared == "CLEARED", f"熔断恢复后告警未清除: {cleared}")

    stopped = expect_status(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/stop", token=ctx.tokens["admin"]
        ),
        200,
    )
    check(stopped.get("state") == "STOPPED", f"熔断后停止实例失败: {stopped}")
    expect_error(
        ctx.client.post(
            f"/v1/driver-instances/{instance_id}/invoke",
            {"method": "info", "params": {}},
            token=ctx.tokens["admin"],
        ),
        500,
        "DRV_LOAD_FAILED",
    )


@case("DRV-15", "DRV", "沙箱资源/网络策略与权限校验", "P1")
def test_drv_15(ctx: Context) -> None:
    overloaded = runtime_driver_manifest()
    overloaded["driverId"] = f"e2e-rt-cpu-{RUN_ID}"
    overloaded["resources"] = {"cpu": "8", "memory": "512Mi"}
    expect_error(
        ctx.client.post(
            "/v1/drivers",
            sign_manifest(overloaded, ctx.driver_signing_key),
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )

    open_network = runtime_driver_manifest()
    open_network["driverId"] = f"e2e-rt-net-{RUN_ID}"
    open_network["network"] = {"allow": ["0.0.0.0/0:443"]}
    expect_error(
        ctx.client.post(
            "/v1/drivers",
            sign_manifest(open_network, ctx.driver_signing_key),
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )

    driver_id = ctx.state.need("runtimeDriverId")
    expect_error(
        ctx.client.post(
            f"/v1/drivers/{driver_id}/instances",
            {"version": "1.0.0"},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )
    expect_status(
        ctx.client.get(
            f"/v1/drivers/{driver_id}/instances", token=ctx.tokens["readonly"]
        ),
        200,
    )


@case("DRV-16", "DRV", "沙箱网络白名单 CIDR+端口与过宽网段校验", "P1")
def test_drv_16(ctx: Context) -> None:
    narrow = runtime_driver_manifest()
    narrow["driverId"] = f"e2e-rt-net-ok-{RUN_ID}"
    narrow["network"] = {"allow": ["10.20.0.0/24:502"]}
    registered = expect_status(
        ctx.client.post(
            "/v1/drivers",
            sign_manifest(narrow, ctx.driver_signing_key),
            token=ctx.tokens["admin"],
        ),
        201,
    )
    driver_id = registered["driverId"]
    check(bool(driver_id), f"具体 CIDR+端口白名单应被接受: {registered}")

    wide = runtime_driver_manifest()
    wide["driverId"] = f"e2e-rt-net-wide-{RUN_ID}"
    wide["network"] = {"allow": ["10.0.0.0/8:502"]}
    expect_error(
        ctx.client.post(
            "/v1/drivers",
            sign_manifest(wide, ctx.driver_signing_key),
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )

    open_v6 = runtime_driver_manifest()
    open_v6["driverId"] = f"e2e-rt-net-v6-{RUN_ID}"
    open_v6["network"] = {"allow": ["::/0:443"]}
    expect_error(
        ctx.client.post(
            "/v1/drivers",
            sign_manifest(open_v6, ctx.driver_signing_key),
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )

    # compose 使用 process 后端，无法落实 CIDR+端口限制时必须显式拒绝而不是静默放行。
    expect_error(
        ctx.client.post(
            f"/v1/drivers/{driver_id}/instances",
            {"version": "1.0.0"},
            token=ctx.tokens["admin"],
        ),
        400,
        "DRV_UNSUPPORTED",
    )


# ---------------------------------------------------------------------------
# 用例：配置版本
# ---------------------------------------------------------------------------


def config_version(suffix: int) -> str:
    return f"9.{int(time.time()) % 100000}.{suffix}"


@case("CFG-01", "CFG", "发布全量配置")
def test_cfg_01(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/configs",
            {
                "scope": {"cellId": "cell-a", "percent": 100},
                "payload": {"telemetryIntervalS": 30},
                "version": config_version(1),
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(body.get("status") == "ACTIVE", f"全量发布应为 ACTIVE: {body}")
    check(bool(body.get("signature")), f"缺少 signature: {body}")
    ctx.state.put("configActiveVersionId", body["versionId"])
    ctx.state.put("configActiveVersion", body["version"])
    ctx.state.put("configActiveRevision", body["revision"])


@case("CFG-02", "CFG", "发布灰度配置", "P1")
def test_cfg_02(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/configs",
            {
                "scope": {"cellId": "cell-a", "percent": 5},
                "payload": {"telemetryIntervalS": 15},
                "version": config_version(2),
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(body.get("status") == "CANARY", f"灰度发布应为 CANARY: {body}")
    ctx.state.put("configCanaryVersionId", body["versionId"])


@case("CFG-03", "CFG", "配置版本列表", "P1")
def test_cfg_03(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/v1/configs", token=ctx.tokens["admin"]), 200)
    ids = {str(item.get("versionId")) for item in body.get("items") or []}
    check(str(ctx.state.need("configActiveVersionId")) in ids, "列表未包含本次 ACTIVE 版本")
    check(str(ctx.state.need("configCanaryVersionId")) in ids, "列表未包含本次 CANARY 版本")


@case("CFG-04", "CFG", "配置回滚到同一版本上一 revision", "P1")
def test_cfg_04(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    version = ctx.state.need("configActiveVersion")
    # 再次发布同一 version，形成新的 revision，从而具备 last-known-good
    republished = expect_status(
        client.post(
            "/v1/configs",
            {
                "scope": {"cellId": "cell-a", "percent": 100},
                "payload": {"telemetryIntervalS": 30},
                "version": version,
            },
            token=token,
        ),
        201,
    )
    new_revision = int(republished["revision"])
    check(
        new_revision > int(ctx.state.need("configActiveRevision")),
        f"revision 应单调递增: {republished}",
    )
    body = expect_status(
        client.post(f"/v1/configs/{republished['versionId']}/rollback", token=token), 200
    )
    check(body.get("status") == "ACTIVE", f"回滚结果应为 ACTIVE: {body}")
    check(body.get("version") == version, f"回滚应保持同一 version: {body}")
    check(
        int(body.get("revision")) > new_revision,
        f"回滚应新增 revision: {body}",
    )


@case("CFG-05", "CFG", "回滚不存在的配置版本", "P2")
def test_cfg_05(ctx: Context) -> None:
    expect_error(
        ctx.client.post(f"/v1/configs/{uuid.uuid4()}/rollback", token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )


@case("CFG-06", "CFG", "设备拉取期望配置")
def test_cfg_06(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    cell_id = ctx.state.need("lifecycleCellId")
    published = expect_status(
        client.post(
            "/v1/configs",
            {
                "scope": {"cellId": cell_id, "percent": 100},
                "payload": {"telemetryIntervalS": 20, "source": "e2e"},
                "version": config_version(6),
            },
            token=token,
        ),
        201,
    )
    pulled = expect_status(
        client.get(f"/v1/devices/{device_id}/config", token=token), 200
    )
    check(
        str(pulled.get("versionId")) == str(published["versionId"]),
        f"拉取版本与发布版本不一致: {pulled}",
    )
    check(pulled.get("targetType") == "DEVICE", f"目标类型应为 DEVICE: {pulled}")
    check(str(pulled.get("targetId")) == device_id, f"目标 ID 不符: {pulled}")
    check(pulled.get("payload", {}).get("source") == "e2e", f"配置内容不符: {pulled}")
    check(bool(pulled.get("signature")), f"缺少 signature: {pulled}")
    check(bool(pulled.get("deliveryId")), f"缺少 deliveryId: {pulled}")
    again = expect_status(
        client.get(f"/v1/devices/{device_id}/config", token=token), 200
    )
    check(
        str(again.get("deliveryId")) == str(pulled.get("deliveryId")),
        f"同一版本重复拉取应复用下发记录: {again}",
    )
    ctx.state.put("configDeliveryVersionId", published["versionId"])
    ctx.state.put("configDeliveryCellId", cell_id)


@case("CFG-07", "CFG", "边缘拉取期望配置与无配置响应", "P1")
def test_cfg_07(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    cell_id = ctx.state.need("configDeliveryCellId")
    edge_id = f"e2e-edge-{RUN_ID}"
    pulled = expect_status(
        client.get(f"/v1/edges/{edge_id}/config?cellId={cell_id}", token=token), 200
    )
    check(
        str(pulled.get("versionId")) == str(ctx.state.need("configDeliveryVersionId")),
        f"边缘配置版本不符: {pulled}",
    )
    check(pulled.get("targetType") == "EDGE", f"目标类型应为 EDGE: {pulled}")
    check(str(pulled.get("targetId")) == edge_id, f"边缘 ID 不符: {pulled}")
    expect_status(
        client.get(f"/v1/edges/{edge_id}/config?cellId=cell-not-exists", token=token),
        204,
    )


# ---------------------------------------------------------------------------
# 用例：边缘代理（本地归一/阈值告警/断网补传）
# ---------------------------------------------------------------------------


def edge_action(edge_id: str) -> str:
    return f"/v1/edges/{edge_id}"


@case("EDGE-01", "EDGE", "注册边缘代理并下发本地阈值规则", "P1")
def test_edge_01(ctx: Context) -> None:
    edge_id = f"e2e-edge-{RUN_ID}"
    body = expect_status(
        ctx.client.put(
            edge_action(edge_id),
            {
                "name": "e2e edge agent",
                "cellId": "cell-a",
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
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("edgeId") == edge_id, f"边缘 ID 不符: {body}")
    check(len(body.get("thresholdRules") or []) == 1, f"阈值规则未落库: {body}")
    check(body.get("status") == "ACTIVE", f"边缘状态应为 ACTIVE: {body}")
    detail = expect_status(
        ctx.client.get(edge_action(edge_id), token=ctx.tokens["admin"]), 200
    )
    check(detail.get("thresholdRules", [{}])[0].get("code") == "edge.overheat", f"规则不符: {detail}")
    listed = expect_status(ctx.client.get("/v1/edges", token=ctx.tokens["admin"]), 200)
    check(
        any(item.get("edgeId") == edge_id for item in listed.get("items") or []),
        "边缘列表未包含本次注册代理",
    )
    expect_error(
        ctx.client.put(
            edge_action(edge_id),
            {"thresholdRules": []},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )
    ctx.state.put("edgeId", edge_id)


@case("EDGE-02", "EDGE", "本地归一：单位换算、设备时间、阈值告警与入队去重", "P0")
def test_edge_02(ctx: Context) -> None:
    edge_id = ctx.state.need("edgeId")
    device_id = seeded_device_id("dev-th-0001")
    telemetry_id = str(uuid.uuid4())
    recovery_id = str(uuid.uuid4())
    now_ms = int(time.time() * 1000)
    hot = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/ingest",
            {
                "deviceId": device_id,
                "raw": {"temperature": 100.4, "humidity": 41, "deviceTs": now_ms - 600_000},
                "units": {"temperature": "F"},
                "eventId": telemetry_id,
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(hot.get("stored", 0) >= 2 and hot.get("duplicates") == 0, f"入队失败: {hot}")
    telemetry = (hot.get("events") or [{}])[0]
    check(
        abs(float(telemetry.get("payload", {}).get("temperature")) - 38.0) < 0.01,
        f"华氏度未换算为摄氏度: {telemetry}",
    )
    check(
        hot.get("units", {}).get("temperature") == "C"
        and hot.get("conversions", {}).get("temperature", {}).get("to") == "C",
        f"单位元数据不符: {hot.get('conversions')}",
    )
    check(
        str(hot.get("deviceTs", "")).endswith("Z") and abs(float(hot.get("skewSeconds") or 0)) > 300,
        f"设备时间未归一或偏差未识别: deviceTs={hot.get('deviceTs')}, skew={hot.get('skewSeconds')}",
    )
    alarms = {
        (item.get("eventKey"), item.get("alarmState"), item.get("level"))
        for item in hot.get("events") or []
        if item.get("eventType") == "alarm"
    }
    check(
        ("edge.overheat", "ACTIVE", "critical") in alarms
        and ("clock_skew", "ACTIVE", "warning") in alarms,
        f"本地阈值/时钟偏差告警缺失: {sorted(alarms)}",
    )

    duplicate = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/ingest",
            {
                "deviceId": device_id,
                "raw": {"temperature": 100.4, "humidity": 41},
                "units": {"temperature": "F"},
                "eventId": telemetry_id,
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        duplicate.get("stored") == 0 and duplicate.get("duplicates", 0) >= 1,
        f"重复 eventId 未去重: {duplicate}",
    )

    recovery = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/ingest",
            {
                "deviceId": device_id,
                "raw": {"temperature": 20.5, "humidity": 40, "deviceTs": now_ms},
                "eventId": recovery_id,
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    cleared = {
        (item.get("eventKey"), item.get("alarmState"))
        for item in recovery.get("events") or []
        if item.get("eventType") == "alarm"
    }
    check(
        ("edge.overheat", "CLEARED") in cleared and ("clock_skew", "CLEARED") in cleared,
        f"阈值恢复事件缺失: {sorted(cleared)}",
    )
    ctx.state.put(
        "edgeEventIds",
        {str(item.get("eventId")) for item in (hot.get("events") or []) + (recovery.get("events") or [])},
    )


@case("EDGE-03", "EDGE", "断网缓存保留与恢复后有序补传、幂等", "P0")
def test_edge_03(ctx: Context) -> None:
    edge_id = ctx.state.need("edgeId")
    offline = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/flush", {"online": False}, token=ctx.tokens["admin"]
        ),
        200,
    )
    check(
        offline.get("offline") is True
        and offline.get("sent") == 0
        and offline.get("remaining", 0) >= 2,
        f"断网时 spool 未保留: {offline}",
    )
    pending = int(offline.get("remaining") or 0)
    online = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/flush",
            {"online": True, "batch": 100},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        online.get("sent") == pending
        and online.get("remaining") == 0
        and online.get("ordered") is True,
        f"恢复后补传不符: sent={online.get('sent')}, remaining={online.get('remaining')}",
    )
    again = expect_status(
        ctx.client.post(
            f"/v1/edges/{edge_id}/flush", {"online": True}, token=ctx.tokens["admin"]
        ),
        200,
    )
    check(
        again.get("sent") == 0 and again.get("remaining") == 0,
        f"重复补传未幂等: {again}",
    )
    ctx.state.put("edgePending", pending)


@case("EDGE-04", "EDGE", "边缘运行状态、权限与租户隔离", "P1")
def test_edge_04(ctx: Context) -> None:
    edge_id = ctx.state.need("edgeId")
    status = expect_status(
        ctx.client.get(f"/v1/edges/{edge_id}/status", token=ctx.tokens["admin"]), 200
    )
    check(status.get("spoolCount") == 0, f"补传后 spool 应为空: {status}")
    check(bool(status.get("lastIngestAt")), f"缺少 lastIngestAt: {status}")
    check(
        bool(status.get("lastFlushAt")),
        f"缺少 lastFlushAt: {status}",
    )
    expect_error(
        ctx.client.post(
            f"/v1/edges/{edge_id}/flush", {"online": True}, token=ctx.tokens["readonly"]
        ),
        403,
        "FORBIDDEN",
    )
    cross = ctx.client.get(edge_action(edge_id), token=ctx.tokens["pilot_admin"])
    check(cross.status == 404, f"跨租户读取边缘应为 404: {cross.status}")
    expect_status(
        ctx.client.delete(edge_action(edge_id), token=ctx.tokens["admin"]), 204
    )
    expect_error(
        ctx.client.get(edge_action(edge_id), token=ctx.tokens["admin"]),
        404,
        "EDGE_NOT_FOUND",
    )


# ---------------------------------------------------------------------------
# 用例：南向协议网关
# ---------------------------------------------------------------------------

GATEWAY_DEVICE_KEY = "dev-th-0001"
DEV_TH_0001 = seeded_device_id(GATEWAY_DEVICE_KEY)


def gateway_name(protocol: str) -> str:
    return f"e2e-gw-{protocol.lower()}-{RUN_ID}"


def gateway_configs() -> dict[str, dict[str, Any]]:
    return {
        "MQTT": {"host": "127.0.0.1", "port": 1883, "simulate": True, "qos": 1},
        "HTTP": {"simulate": True},
        "TCP": {"host": "127.0.0.1", "port": 19001, "simulate": True},
        "SIP": {"host": "127.0.0.1", "port": 15061, "simulate": True},
        "MODBUS": {
            "host": "127.0.0.1",
            "port": 1502,
            "deviceKey": GATEWAY_DEVICE_KEY,
            "simulate": True,
        },
        "OPC_UA": {
            "host": "127.0.0.1",
            "port": 14841,
            "deviceKey": GATEWAY_DEVICE_KEY,
            "simulate": True,
        },
    }


def gateway_create(
    ctx: Context, protocol: str, config: dict[str, Any] | None = None
) -> dict[str, Any]:
    body = expect_status(
        ctx.client.post(
            "/v1/gateways",
            {
                "name": gateway_name(protocol),
                "protocol": "GB28181" if protocol == "SIP" else protocol,
                "config": config if config is not None else gateway_configs()[protocol],
                "description": "e2e gateway",
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    ctx.cleanup_gateways.append(body["gatewayId"])
    return body


def gateway_point(
    ctx: Context,
    gateway_id: str,
    source: str,
    target: str,
    data_type: str = "float",
    metadata: dict[str, Any] | None = None,
) -> dict[str, Any]:
    return expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/points",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "source": source,
                "target": target,
                "dataType": data_type,
                "metadata": metadata or {},
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )


@case("GW-01", "GW", "创建六类协议网关并查询列表/详情", "P0")
def test_gw_01(ctx: Context) -> None:
    ids: dict[str, str] = {}
    for protocol in gateway_configs():
        body = gateway_create(ctx, protocol)
        check(body.get("protocol") == protocol, f"{protocol} 协议规范化不符: {body}")
        check(body.get("status") == "STOPPED", f"新网关应为 STOPPED: {body}")
        ids[protocol] = body["gatewayId"]
    listed = expect_status(
        ctx.client.get("/v1/gateways?limit=50", token=ctx.tokens["admin"]), 200
    )
    listed_ids = {item.get("gatewayId") for item in listed.get("items") or []}
    check(set(ids.values()) <= listed_ids, "网关列表缺少本次创建的网关")
    filtered = expect_status(
        ctx.client.get("/v1/gateways?protocol=MODBUS", token=ctx.tokens["admin"]), 200
    )
    check(
        all(item.get("protocol") == "MODBUS" for item in filtered.get("items") or []),
        "协议过滤结果包含非 MODBUS 网关",
    )
    detail = expect_status(
        ctx.client.get(f"/v1/gateways/{ids['MQTT']}", token=ctx.tokens["admin"]), 200
    )
    check(detail.get("gatewayId") == ids["MQTT"], "网关详情 ID 不符")
    ctx.state.put("gatewayIds", ids)


@case("GW-02", "GW", "网关配置校验、错误码、权限与租户隔离", "P0")
def test_gw_02(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    expect_error(
        ctx.client.post(
            "/v1/gateways",
            {"name": f"e2e-gw-bad-{RUN_ID}", "protocol": "FTP", "config": {}},
            token=ctx.tokens["admin"],
        ),
        400,
        "GW_PROTOCOL_UNSUPPORTED",
    )
    expect_error(
        ctx.client.post(
            "/v1/gateways",
            {
                "name": f"e2e-gw-nohost-{RUN_ID}",
                "protocol": "MQTT",
                "config": {"port": 1883},
            },
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_CONFIG_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/gateways",
            {
                "name": f"e2e-gw-nodev-{RUN_ID}",
                "protocol": "MODBUS",
                "config": {"simulate": True},
            },
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_CONFIG_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/gateways",
            {
                "name": gateway_name("MQTT"),
                "protocol": "MQTT",
                "config": gateway_configs()["MQTT"],
            },
            token=ctx.tokens["admin"],
        ),
        409,
        "GW_DUPLICATE",
    )
    expect_error(
        ctx.client.post(
            "/v1/gateways",
            {"name": f"e2e-gw-ro-{RUN_ID}", "protocol": "HTTP", "config": {}},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )
    expect_error(
        ctx.client.get(f"/v1/gateways/{ids['MQTT']}", token=ctx.tokens["pilot_admin"]),
        404,
        "GW_NOT_FOUND",
    )
    expect_error(
        ctx.client.post(
            f"/v1/gateways/{ids['MQTT']}/points",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "source": "temperature",
                "target": "temperature",
                "dataType": "gaussian",
            },
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_POINT_INVALID",
    )


@case("GW-03", "GW", "网关启动/健康/重复启动与运行中删除保护", "P0")
def test_gw_03(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    for protocol, gateway_id in ids.items():
        body = expect_status(
            ctx.client.post(f"/v1/gateways/{gateway_id}/start", token=ctx.tokens["admin"]),
            200,
        )
        check(body.get("status") == "RUNNING", f"{protocol} 启动状态不符: {body}")
    health = expect_status(
        ctx.client.get(f"/v1/gateways/{ids['MQTT']}/health", token=ctx.tokens["admin"]),
        200,
    )
    check(health.get("status") == "CONNECTED", f"模拟网关健康状态不符: {health}")
    check(health.get("connections") == 0, f"健康连接数应为 0: {health}")
    expect_error(
        ctx.client.post(f"/v1/gateways/{ids['MQTT']}/start", token=ctx.tokens["admin"]),
        409,
        "GW_ALREADY_RUNNING",
    )
    expect_error(
        ctx.client.delete(f"/v1/gateways/{ids['TCP']}", token=ctx.tokens["admin"]),
        409,
        "GW_INVALID_STATE",
    )
    stopped = expect_status(
        ctx.client.post(f"/v1/gateways/{ids['HTTP']}/stop", token=ctx.tokens["admin"]),
        200,
    )
    check(stopped.get("status") == "STOPPED", f"停止状态不符: {stopped}")
    restarted = expect_status(
        ctx.client.post(f"/v1/gateways/{ids['HTTP']}/start", token=ctx.tokens["admin"]),
        200,
    )
    check(restarted.get("status") == "RUNNING", f"重启状态不符: {restarted}")


@case("GW-04", "GW", "点位映射 CRUD、重复与数据类型校验", "P1")
def test_gw_04(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["HTTP"]
    point = gateway_point(ctx, gateway_id, "temperature", "temperature")
    listed = expect_status(
        ctx.client.get(f"/v1/gateways/{gateway_id}/points", token=ctx.tokens["admin"]),
        200,
    )
    check(
        any(item.get("pointId") == point["pointId"] for item in listed.get("items") or []),
        "点位列表未包含新建映射",
    )
    updated = expect_status(
        ctx.client.patch(
            f"/v1/gateways/{gateway_id}/points/{point['pointId']}",
            {"scale": 0.5, "unit": "C"},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(updated.get("scale") == 0.5, f"点位缩放未更新: {updated}")
    expect_error(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/points",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "source": "temperature",
                "target": "temperature",
                "dataType": "float",
            },
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_POINT_INVALID",
    )
    expect_status(
        ctx.client.delete(
            f"/v1/gateways/{gateway_id}/points/{point['pointId']}",
            token=ctx.tokens["admin"],
        ),
        204,
    )
    empty = expect_status(
        ctx.client.get(f"/v1/gateways/{gateway_id}/points", token=ctx.tokens["admin"]),
        200,
    )
    check(not empty.get("items"), "删除后点位列表应为空")
    ctx.state.put("gwHttpPoint", gateway_point(ctx, gateway_id, "temperature", "temperature"))


@case("GW-05", "GW", "MQTT 上行解码、点位映射、连接登记与下行编码", "P0")
def test_gw_05(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["MQTT"]
    gateway_point(ctx, gateway_id, "temperature", "temperature")
    topic = f"v1/{DEMO_TENANT}/device/{GATEWAY_DEVICE_KEY}/up"
    body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"topic": topic, "payload": {"temperature": 21.5}},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("deviceKey") == GATEWAY_DEVICE_KEY, f"上行设备键不符: {body}")
    check(body.get("deviceId") == DEV_TH_0001, f"上行设备 ID 不符: {body}")
    check(
        abs(float((body.get("decoded") or {}).get("temperature")) - 21.5) < 0.001,
        f"MQTT 点位映射结果不符: {body.get('decoded')}",
    )
    check(
        (body.get("envelope") or {}).get("protocol") == "MQTT",
        f"上行信封协议不符: {body.get('envelope')}",
    )
    connections = expect_status(
        ctx.client.get(f"/v1/gateways/{gateway_id}/connections", token=ctx.tokens["admin"]),
        200,
    )
    check(
        any(item.get("deviceKey") == GATEWAY_DEVICE_KEY for item in connections.get("items") or []),
        "上行后连接登记缺失",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "setTemperature",
                "params": {"temperature": 20},
                "commandId": f"e2e-gw-cmd-{RUN_ID}",
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(
        downlink.get("sent") is False
        and str(encoded.get("topic", "")).endswith(f"/{GATEWAY_DEVICE_KEY}/down")
        and (encoded.get("payload") or {}).get("service") == "setTemperature",
        f"MQTT 下行编码不符: {downlink}",
    )
    expect_error(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {"service": "setTemperature", "params": {}},
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_ENCODE_FAILED",
    )


@case("GW-06", "GW", "HTTP 上行解码、下行编码与接入鉴权", "P0")
def test_gw_06(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["HTTP"]
    ctx.state.need("gwHttpPoint")
    body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"deviceKey": GATEWAY_DEVICE_KEY, "payload": {"temperature": 22.5}},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        abs(float((body.get("decoded") or {}).get("temperature")) - 22.5) < 0.001,
        f"HTTP 点位映射结果不符: {body.get('decoded')}",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "setTemperature",
                "params": {"temperature": 22},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(
        downlink.get("sent") is False
        and encoded.get("method") == "POST"
        and (encoded.get("body") or {}).get("params", {}).get("temperature") == 22,
        f"HTTP 下行编码不符: {downlink}",
    )
    expect_error(
        ctx.client.post(f"/v1/gateways/{gateway_id}/ingest", {"temperature": 1}),
        401,
        "AUTH_INVALID_TOKEN",
    )


@case("GW-07", "GW", "私有 TCP 长度前缀帧上行与下行编码", "P0")
def test_gw_07(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["TCP"]
    gateway_point(ctx, gateway_id, "temperature", "temperature")
    dict_body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"deviceKey": GATEWAY_DEVICE_KEY, "payload": {"temperature": 23.5}},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        abs(float((dict_body.get("decoded") or {}).get("temperature")) - 23.5) < 0.001,
        f"TCP 字典帧映射不符: {dict_body.get('decoded')}",
    )
    raw = json.dumps(
        {"deviceKey": GATEWAY_DEVICE_KEY, "payload": {"temperature": 24.5}},
        separators=(",", ":"),
    ).encode()
    framed = struct.pack(">I", len(raw)) + raw
    frame_body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"encoding": "base64", "data": base64.b64encode(framed).decode()},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        abs(float((frame_body.get("decoded") or {}).get("temperature")) - 24.5) < 0.001,
        f"TCP 长度前缀帧映射不符: {frame_body.get('decoded')}",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "setTemperature",
                "params": {"temperature": 24},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(encoded.get("encoding") == "base64", f"TCP 下行非二进制帧: {downlink}")
    data = base64.b64decode(encoded.get("data", ""))
    size = struct.unpack(">I", data[:4])[0]
    decoded = json.loads(data[4 : 4 + size])
    check(
        decoded.get("service") == "setTemperature"
        and decoded.get("params", {}).get("temperature") == 24,
        f"TCP 下行帧内容不符: {decoded}",
    )
    expect_error(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {
                    "encoding": "base64",
                    "data": base64.b64encode(b"not-a-frame").decode(),
                },
            },
            token=ctx.tokens["admin"],
        ),
        422,
        "GW_DECODE_FAILED",
    )


@case("GW-08", "GW", "SIP/GB28181 信令解析与下行 MESSAGE 编码", "P0")
def test_gw_08(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["SIP"]
    gateway_point(ctx, gateway_id, "method", "sipMethod", "string")
    register = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {
                    "message": (
                        "REGISTER sip:34020000002000000001@127.0.0.1 SIP/2.0\r\n"
                        f"From: <sip:{GATEWAY_DEVICE_KEY}@127.0.0.1>;tag=1\r\n"
                        f"To: <sip:{GATEWAY_DEVICE_KEY}@127.0.0.1>\r\n"
                        "Call-ID: e2e-register\r\nCSeq: 1 REGISTER\r\nContent-Length: 0\r\n\r\n"
                    )
                },
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    envelope = register.get("envelope") or {}
    check(
        envelope.get("eventType") == "lifecycle"
        and envelope.get("eventKey") == "sip.register"
        and (register.get("decoded") or {}).get("sipMethod") == "REGISTER",
        f"SIP REGISTER 解析不符: {register}",
    )
    message = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {
                    "message": (
                        "MESSAGE sip:34020000002000000001@127.0.0.1 SIP/2.0\r\n"
                        f"From: <sip:{GATEWAY_DEVICE_KEY}@127.0.0.1>;tag=2\r\n"
                        f"To: <sip:34020000002000000001@127.0.0.1>\r\n"
                        "Call-ID: e2e-message\r\nCSeq: 2 MESSAGE\r\n"
                        "Content-Type: Application/MANSCDP+xml\r\n\r\n"
                        "<Notify><CmdType>Keepalive</CmdType>"
                        f"<DeviceID>{GATEWAY_DEVICE_KEY}</DeviceID><Status>OK</Status></Notify>"
                    )
                },
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        (message.get("envelope") or {}).get("eventKey") == "gb28181.keepalive",
        f"GB28181 MESSAGE 解析不符: {message.get('envelope')}",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "queryCatalog",
                "params": {"cmdType": "Catalog"},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(
        encoded.get("method") == "MESSAGE"
        and "<CmdType>Catalog</CmdType>" in str(encoded.get("message", "")),
        f"SIP 下行编码不符: {downlink}",
    )


@case("GW-09", "GW", "Modbus 寄存器上行映射与写寄存器下行编码", "P0")
def test_gw_09(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["MODBUS"]
    gateway_point(ctx, gateway_id, "40001", "temperature", "float", {"count": 2})
    body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"deviceKey": GATEWAY_DEVICE_KEY, "registers": {"40001": 24.5}},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        abs(float((body.get("decoded") or {}).get("temperature")) - 24.5) < 0.001,
        f"Modbus 点位映射结果不符: {body.get('decoded')}",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "writeRegister",
                "params": {"temperature": 20},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(
        encoded.get("function") == 6
        and encoded.get("address") == 0
        and encoded.get("values") == [20]
        and (encoded.get("frame") or {}).get("encoding") == "base64",
        f"Modbus 下行编码不符: {downlink}",
    )


@case("GW-10", "GW", "OPC UA 节点上行映射与 Write 下行编码", "P0")
def test_gw_10(ctx: Context) -> None:
    ids = ctx.state.need("gatewayIds")
    gateway_id = ids["OPC_UA"]
    node = "ns=2;s=Temperature"
    gateway_point(ctx, gateway_id, node, "temperature")
    body = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/uplink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "frame": {"deviceKey": GATEWAY_DEVICE_KEY, "nodes": {node: 25.5}},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        abs(float((body.get("decoded") or {}).get("temperature")) - 25.5) < 0.001,
        f"OPC UA 点位映射结果不符: {body.get('decoded')}",
    )
    downlink = expect_status(
        ctx.client.post(
            f"/v1/gateways/{gateway_id}/downlink",
            {
                "deviceKey": GATEWAY_DEVICE_KEY,
                "service": "writeNode",
                "params": {"temperature": 19.5},
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    encoded = downlink.get("encoded") or {}
    check(
        (encoded.get("nodes") or {}).get(node) == 19.5
        and (encoded.get("frame") or {}).get("encoding") == "base64",
        f"OPC UA 下行编码不符: {downlink}",
    )


# ---------------------------------------------------------------------------
# 用例：平台直收设备数据（HTTP/MQTT 直连）
# ---------------------------------------------------------------------------


def direct_headers(
    *, device_key: str = DIRECT_DEVICE_KEY, secret: str | None = DIRECT_DEVICE_SECRET,
    tenant: str = DEMO_TENANT,
) -> dict[str, str]:
    headers = {"X-Device-Key": device_key, "X-Tenant-Id": tenant}
    if secret is not None:
        headers["X-Device-Secret"] = secret
    return headers


def direct_message(event_id: str | None = None, **overrides: Any) -> dict[str, Any]:
    message: dict[str, Any] = {
        "eventId": event_id or str(uuid.uuid4()),
        "eventType": "telemetry",
        "eventKey": "sensor.mapping",
        "level": "info",
        "deviceTs": iso_z(utc_now()),
        "rawCode": "e2e",
        "payload": {"temperature": 36.6, "humidity": 55},
    }
    message.update(overrides)
    return message


@case("DI-01", "DI", "HTTP 直报成功、按 eventId 幂等与接入统计", "P0")
def test_di_01(ctx: Context) -> None:
    event_id = str(uuid.uuid4())
    message = direct_message(event_id)
    accepted = expect_status(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(),
        ),
        202,
    )
    items = accepted.get("items") or []
    check(
        accepted.get("accepted") == 1
        and accepted.get("duplicates") == 0
        and accepted.get("channel") == "http"
        and items
        and items[0].get("eventId") == event_id
        and items[0].get("status") == "accepted",
        f"HTTP 直报响应不符: {accepted}",
    )
    duplicate = expect_status(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(),
        ),
        202,
    )
    check(
        duplicate.get("accepted") == 0 and duplicate.get("duplicates") == 1,
        f"重复 eventId 未按幂等处理: {duplicate}",
    )
    stats = expect_status(
        ctx.client.get("/v1/ingest/stats", token=ctx.tokens["admin"]), 200
    )
    check(
        int(stats.get("httpAccepted", 0)) >= 1 and "mqttDropped" in stats,
        f"接入统计不符: {stats}",
    )
    expect_error(ctx.client.get("/v1/ingest/stats"), 401, "AUTH_INVALID_TOKEN")


@case("DI-02", "DI", "设备凭据、租户身份与设备状态校验", "P0")
def test_di_02(ctx: Context) -> None:
    message = direct_message()
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(secret="wrong"),
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(secret=None),
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(device_key="dev-unknown-9999"),
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(tenant=PILOT_TENANT),
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [message]},
            headers=direct_headers(
                device_key="dev-th-0004", secret="secret:dev-th-0004"
            ),
        ),
        409,
        "DEV_INVALID_STATE",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [direct_message(tenantId=PILOT_TENANT)]},
            headers=direct_headers(),
        ),
        403,
        "TENANT_MISMATCH",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [direct_message(deviceId=str(uuid.uuid4()))]},
            headers=direct_headers(),
        ),
        403,
        "FORBIDDEN",
    )


@case("DI-03", "DI", "报文体校验、批量上限、时钟偏差与超大报文", "P1")
def test_di_03(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": {}},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": []},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [{"eventType": "not-a-type", "payload": {"x": 1}}]},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [{"eventType": "telemetry", "payload": {}}]},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [direct_message() for _ in range(101)]},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    future = iso_z(utc_now() + timedelta(hours=1))
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [direct_message(deviceTs=future)]},
            headers=direct_headers(),
        ),
        422,
        "EVT_SCHEMA_INVALID",
    )
    expect_error(
        ctx.client.post(
            "/v1/ingest/http/messages",
            {"messages": [{"payload": {"blob": "x" * (1024 * 1024 + 2048)}}]},
            headers=direct_headers(),
        ),
        413,
        "EVT_PAYLOAD_TOO_LARGE",
    )


@case("DI-04", "DI", "MQTT 鉴权钩子与主题 ACL", "P1")
def test_di_04(ctx: Context) -> None:
    username = f"{DEMO_TENANT}:{DIRECT_DEVICE_KEY}"
    allow = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/auth",
            {"username": username, "password": DIRECT_DEVICE_SECRET},
        ),
        200,
    )
    check(allow.get("result") == "allow", f"MQTT 鉴权未放行: {allow}")
    deny = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/auth", {"username": username, "password": "wrong"}
        ),
        200,
    )
    check(deny.get("result") == "deny", f"MQTT 错误口令未拒绝: {deny}")
    unknown = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/auth",
            {"username": f"{DEMO_TENANT}:dev-unknown-9999", "password": "x"},
        ),
        200,
    )
    check(unknown.get("result") == "deny", f"MQTT 未知设备未拒绝: {unknown}")
    topic = f"v1/{DEMO_TENANT}/sensor/{DEV_TH_0001}/up"
    acl_allow = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/acl",
            {"username": username, "topic": topic, "action": "publish"},
        ),
        200,
    )
    check(acl_allow.get("result") == "allow", f"MQTT 自有主题未放行: {acl_allow}")
    acl_deny = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/acl",
            {
                "username": username,
                "topic": f"v1/{DEMO_TENANT}/sensor/{uuid.uuid4()}/up",
                "action": "publish",
            },
        ),
        200,
    )
    check(acl_deny.get("result") == "deny", f"MQTT 越权主题未拒绝: {acl_deny}")
    subscribe = expect_status(
        ctx.client.post(
            "/v1/ingest/mqtt/acl",
            {"username": username, "topic": topic, "action": "subscribe"},
        ),
        200,
    )
    check(subscribe.get("result") == "deny", f"MQTT 订阅未拒绝: {subscribe}")


# ---------------------------------------------------------------------------
# 用例：设备证书、密钥与 mTLS
# ---------------------------------------------------------------------------


def mtls_headers(cert_pem: str) -> dict[str, str]:
    return {"X-Client-Cert": parse.quote(cert_pem, safe="")}


@case("KEY-01", "KEY", "签发设备证书并一次性下发私钥")
def test_key_01(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    body = expect_status(
        client.post(
            f"/v1/devices/{device_id}/certificates", {"keyType": "ec"}, token=token
        ),
        201,
    )
    check(body.get("status") == "ACTIVE", f"签发后状态应为 ACTIVE: {body}")
    check(bool(body.get("privateKeyPem")), f"服务端生成密钥时应一次性返回私钥: {body}")
    check(
        str(body.get("certificatePem", "")).startswith("-----BEGIN CERTIFICATE-----"),
        f"证书 PEM 非法: {body}",
    )
    check(
        str(body.get("chainPem", "")).startswith("-----BEGIN CERTIFICATE-----"),
        f"证书链 PEM 非法: {body}",
    )
    check(bool(body.get("fingerprintSha256")), f"缺少指纹: {body}")
    ctx.state.put("certId", str(body["certId"]))
    ctx.state.put("certPem", body["certificatePem"])


@case("KEY-02", "KEY", "已有生效证书时重复签发被拒绝")
def test_key_02(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    expect_error(
        client.post(
            f"/v1/devices/{device_id}/certificates", {"keyType": "ec"}, token=token
        ),
        409,
        "DEV_INVALID_STATE",
    )


@case("KEY-03", "KEY", "证书列表与详情查询", "P1")
def test_key_03(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    cert_id = ctx.state.need("certId")
    listed = expect_status(
        client.get(f"/v1/devices/{device_id}/certificates", token=token), 200
    )
    check(
        any(str(item.get("certId")) == cert_id for item in listed.get("items", [])),
        f"证书列表缺少新证书: {listed}",
    )
    detail = expect_status(
        client.get(f"/v1/devices/{device_id}/certificates/{cert_id}", token=token), 200
    )
    check(str(detail.get("certId")) == cert_id, f"证书详情不符: {detail}")
    check(detail.get("status") == "ACTIVE", f"证书状态应为 ACTIVE: {detail}")


@case("KEY-04", "KEY", "CA 证书信息与 CRL 下载", "P1")
def test_key_04(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    ca = expect_status(client.get("/v1/device-ca", token=token), 200)
    check(
        str(ca.get("certificatePem", "")).startswith("-----BEGIN CERTIFICATE-----"),
        f"CA 证书 PEM 非法: {ca}",
    )
    check(bool(ca.get("fingerprintSha256")), f"CA 缺少指纹: {ca}")
    crl = client.get("/v1/device-ca/crl")
    check(crl.status == 200, f"CRL 下载期望 200，实际 {crl.status}: {crl.snippet()}")
    check("BEGIN X509 CRL" in crl.text(), f"CRL 内容非法: {crl.snippet()}")
    check(
        "pkix-crl" in crl.headers.get("content-type", ""),
        f"CRL Content-Type 非法: {crl.headers}",
    )


@case("KEY-05", "KEY", "mTLS 握手校验客户端证书")
def test_key_05(ctx: Context) -> None:
    client = ctx.client
    device_id = ctx.state.need("lifecycleDeviceId")
    cert_pem = ctx.state.need("certPem")
    body = expect_status(
        client.post("/v1/device-access/handshake", headers=mtls_headers(cert_pem)), 200
    )
    check(str(body.get("deviceId")) == device_id, f"握手设备不符: {body}")
    check(body.get("authMethod") == "mtls", f"认证方式应为 mtls: {body}")
    check(bool(body.get("certificateId")), f"缺少 certificateId: {body}")
    check(bool(body.get("cellId")), f"缺少 cellId: {body}")


@case("KEY-06", "KEY", "mTLS 缺失或非法证书被拒绝", "P1")
def test_key_06(ctx: Context) -> None:
    client = ctx.client
    expect_error(client.post("/v1/device-access/handshake"), 401, "AUTH_INVALID_TOKEN")
    expect_error(
        client.post(
            "/v1/device-access/handshake",
            headers={"X-Client-Cert": parse.quote("not-a-certificate", safe="")},
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )


@case("KEY-07", "KEY", "证书轮换双信任")
def test_key_07(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    old_pem = ctx.state.need("certPem")
    rotated = expect_status(
        client.post(
            f"/v1/devices/{device_id}/certificates/rotate",
            {"keyType": "ec"},
            token=token,
        ),
        201,
    )
    check(
        rotated.get("previous", {}).get("status") == "ROTATING",
        f"旧证书应进入 ROTATING: {rotated}",
    )
    new_pem = rotated.get("certificatePem")
    check(bool(new_pem), f"轮换响应缺少新证书: {rotated}")
    expect_status(
        client.post("/v1/device-access/handshake", headers=mtls_headers(old_pem)), 200
    )
    expect_status(
        client.post("/v1/device-access/handshake", headers=mtls_headers(new_pem)), 200
    )
    ctx.state.put("rotatedCertId", str(rotated["certId"]))
    ctx.state.put("rotatedCertPem", new_pem)


@case("KEY-08", "KEY", "吊销后新证书被拒绝、旧证书仍可用")
def test_key_08(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    old_pem = ctx.state.need("certPem")
    new_cert_id = ctx.state.need("rotatedCertId")
    new_pem = ctx.state.need("rotatedCertPem")
    revoked = expect_status(
        client.post(
            f"/v1/devices/{device_id}/certificates/{new_cert_id}/revoke",
            {"reason": "e2e"},
            token=token,
        ),
        200,
    )
    check(revoked.get("status") == "REVOKED", f"吊销后状态应为 REVOKED: {revoked}")
    expect_error(
        client.post("/v1/device-access/handshake", headers=mtls_headers(new_pem)),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_status(
        client.post("/v1/device-access/handshake", headers=mtls_headers(old_pem)), 200
    )


@case("KEY-09", "KEY", "mTLS 设备心跳", "P1")
def test_key_09(ctx: Context) -> None:
    client = ctx.client
    cert_pem = ctx.state.need("certPem")
    body = expect_status(
        client.post("/v1/device-access/heartbeat", headers=mtls_headers(cert_pem)), 200
    )
    check(body.get("status") == "ACTIVE", f"mTLS 心跳后状态应为 ACTIVE: {body}")
    check(bool(body.get("lastHeartbeatAt")), f"缺少 lastHeartbeatAt: {body}")


@case("KEY-10", "KEY", "mTLS 设备配置拉取", "P1")
def test_key_10(ctx: Context) -> None:
    client = ctx.client
    device_id = ctx.state.need("lifecycleDeviceId")
    cert_pem = ctx.state.need("certPem")
    body = expect_status(
        client.get("/v1/device-access/config", headers=mtls_headers(cert_pem)), 200
    )
    check(body.get("targetType") == "DEVICE", f"配置目标类型应为 DEVICE: {body}")
    check(str(body.get("targetId")) == device_id, f"配置目标 ID 不符: {body}")
    check(bool(body.get("signature")), f"配置缺少签名: {body}")


@case("KEY-11", "KEY", "只读角色无证书签发权限", "P1")
def test_key_11(ctx: Context) -> None:
    client = ctx.client
    device_id = ctx.state.need("lifecycleDeviceId")
    expect_error(
        client.post(
            f"/v1/devices/{device_id}/certificates",
            {"keyType": "ec"},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )


@case("KEY-12", "KEY", "不存在的设备签发证书返回 DEV_NOT_FOUND", "P2")
def test_key_12(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    expect_error(
        client.post(
            f"/v1/devices/{uuid.uuid4()}/certificates", {"keyType": "ec"}, token=token
        ),
        404,
        "DEV_NOT_FOUND",
    )


@case("KEY-13", "KEY", "证书跨租户隔离", "P1")
def test_key_13(ctx: Context) -> None:
    client = ctx.client
    device_id = ctx.state.need("lifecycleDeviceId")
    expect_error(
        client.get(
            f"/v1/devices/{device_id}/certificates", token=ctx.tokens["pilot_admin"]
        ),
        404,
        "DEV_NOT_FOUND",
    )


@case("KEY-14", "KEY", "设备 mTLS 回执推进指令状态")
def test_key_14(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    cert_pem = ctx.state.need("certPem")
    created = expect_status(
        client.post(
            f"/v1/devices/{device_id}/commands",
            {
                "service": "reboot",
                "params": {"delay": 0},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-receipt-{RUN_ID}",
            },
            token=token,
        ),
        201,
    )
    command_id = str(created["commandId"])
    ctx.state.put("receiptCommandId", command_id)
    for state, expected in (("accepted", "ACKED"), ("running", "RUNNING"), ("succeeded", "SUCCEEDED")):
        body = expect_status(
            client.post(
                "/v1/device-access/command-replies",
                {
                    "commandId": command_id,
                    "state": state,
                    "replyId": f"{state}-{RUN_ID}",
                },
                headers=mtls_headers(cert_pem),
            ),
            200,
        )
        check(body.get("state") == expected, f"{state} 回执后状态应为 {expected}: {body}")
        check(body.get("replyState") == state, f"回执原文不符: {body}")
        check(body.get("lateReply") is False, f"正常回执不应标记迟到: {body}")
        check(body.get("duplicate") is False, f"首次回执不应判重: {body}")
    detail = expect_status(client.get(f"/v1/commands/{command_id}", token=token), 200)
    check(detail.get("state") == "SUCCEEDED", f"回执后指令应为 SUCCEEDED: {detail}")


@case("KEY-15", "KEY", "回执去重、迟到保护与关联校验")
def test_key_15(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    device_id = ctx.state.need("lifecycleDeviceId")
    cert_pem = ctx.state.need("certPem")
    command_id = ctx.state.need("receiptCommandId")

    duplicate = expect_status(
        client.post(
            "/v1/device-access/command-replies",
            {
                "commandId": command_id,
                "state": "succeeded",
                "replyId": f"succeeded-{RUN_ID}",
            },
            headers=mtls_headers(cert_pem),
        ),
        200,
    )
    check(duplicate.get("duplicate") is True, f"相同 replyId 应判重: {duplicate}")
    check(duplicate.get("state") == "SUCCEEDED", f"重复回执不应改终态: {duplicate}")

    late = expect_status(
        client.post(
            "/v1/device-access/command-replies",
            {
                "commandId": command_id,
                "state": "failed",
                "error": {"code": "E2E_LATE"},
                "replyId": f"late-{RUN_ID}",
            },
            headers=mtls_headers(cert_pem),
        ),
        200,
    )
    check(late.get("lateReply") is True, f"终态后回执应标记迟到: {late}")
    check(late.get("state") == "SUCCEEDED", f"迟到回执不应改写终态: {late}")

    key = f"e2e-receipt-key-{RUN_ID}"
    key_cmd = expect_status(
        client.post(
            f"/v1/devices/{device_id}/commands",
            {
                "service": "reboot",
                "params": {"delay": 1},
                "timeoutMs": 5000,
                "idempotencyKey": key,
            },
            token=token,
        ),
        201,
    )
    by_key = expect_status(
        client.post(
            "/v1/device-access/command-replies",
            {"idempotencyKey": key, "state": "accepted"},
            headers=mtls_headers(cert_pem),
        ),
        200,
    )
    check(
        str(by_key.get("commandId")) == str(key_cmd.get("commandId")),
        f"幂等键关联指令不符: {by_key}",
    )
    check(by_key.get("state") == "ACKED", f"幂等键回执应推进到 ACKED: {by_key}")

    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {"commandId": str(uuid.uuid4()), "state": "accepted"},
            headers=mtls_headers(cert_pem),
        ),
        404,
        "DEV_NOT_FOUND",
    )
    other = expect_status(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands",
            {
                "service": "ptz.move",
                "params": {"pan": 1},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-receipt-other-{RUN_ID}",
            },
            token=token,
        ),
        201,
    )
    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {"commandId": str(other["commandId"]), "state": "accepted"},
            headers=mtls_headers(cert_pem),
        ),
        404,
        "DEV_NOT_FOUND",
    )
    client.post(
        f"/v1/devices/{DEV_CAM_0001}/commands/{other['commandId']}/cancel", token=token
    )
    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {"commandId": command_id, "state": "accepted"},
        ),
        401,
        "AUTH_INVALID_TOKEN",
    )
    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {"commandId": command_id, "state": "bogus"},
            headers=mtls_headers(cert_pem),
        ),
        400,
        "INVALID_ARGUMENT",
    )
    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {"state": "accepted"},
            headers=mtls_headers(cert_pem),
        ),
        400,
        "CMD_REPLY_INVALID",
    )
    expect_error(
        client.post(
            "/v1/device-access/command-replies",
            {
                "commandId": command_id,
                "state": "accepted",
                "deviceTs": iso_z(utc_now() + timedelta(days=1)),
            },
            headers=mtls_headers(cert_pem),
        ),
        400,
        "INVALID_ARGUMENT",
    )


# ---------------------------------------------------------------------------
# 用例：运行时链路
# ---------------------------------------------------------------------------


@case("RT-01", "RT", "下发设备指令")
def test_rt_01(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands",
            {
                "service": "ptz.move",
                "params": {"pan": 30, "tilt": 5},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-cmd-{RUN_ID}",
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(body.get("state") in ("QUEUED", "SENT"), f"指令状态异常: {body}")
    check(bool(body.get("cellId")), f"缺少 cellId: {body}")
    check(isinstance(body.get("epoch"), int), f"epoch 应为整数: {body}")
    check(bool(body.get("expiresAt")), f"缺少 expiresAt: {body}")
    ctx.state.put("commandId", body["commandId"])


@case("RT-02", "RT", "同幂等键同载荷重复下发")
def test_rt_02(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands",
            {
                "service": "ptz.move",
                "params": {"pan": 30, "tilt": 5},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-cmd-{RUN_ID}",
            },
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(
        str(body.get("commandId")) == str(ctx.state.need("commandId")),
        f"幂等返回 commandId 不一致: {body}",
    )


@case("RT-03", "RT", "同幂等键不同载荷被拒绝")
def test_rt_03(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands",
            {
                "service": "ptz.move",
                "params": {"pan": 90},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-cmd-{RUN_ID}",
            },
            token=ctx.tokens["admin"],
        ),
        409,
        "CMD_DUPLICATE",
    )


@case("RT-04", "RT", "指令状态回读", "P1")
def test_rt_04(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get(f"/v1/commands/{ctx.state.need('commandId')}", token=ctx.tokens["admin"]),
        200,
    )
    check(
        str(body.get("commandId")) == str(ctx.state.need("commandId")),
        f"commandId 不符: {body}",
    )
    check(body.get("service") == "ptz.move", f"service 不符: {body}")


@case("RT-05", "RT", "设备指令列表", "P1")
def test_rt_05(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get(f"/v1/devices/{DEV_CAM_0001}/commands", token=ctx.tokens["admin"]), 200
    )
    ids = {str(item.get("commandId")) for item in body.get("items") or []}
    check(str(ctx.state.need("commandId")) in ids, f"指令列表未包含本次指令: {body}")


@case("RT-06", "RT", "取消未终态指令", "P1")
def test_rt_06(ctx: Context) -> None:
    command_id = ctx.state.need("commandId")
    body = expect_status(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/cancel",
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("state") == "CANCELED", f"取消后状态应为 CANCELED: {body}")


@case("RT-07", "RT", "终态指令不可重复取消", "P1")
def test_rt_07(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{ctx.state.need('commandId')}/cancel",
            token=ctx.tokens["admin"],
        ),
        409,
        "CMD_REJECTED",
    )


@case("RT-08", "RT", "退役设备拒绝指令")
def test_rt_08(ctx: Context) -> None:
    expect_error(
        ctx.client.post(
            f"/v1/devices/{DEV_TH_0004_RETIRED}/commands",
            {"service": "reboot", "params": {}},
            token=ctx.tokens["admin"],
        ),
        409,
        "DEV_INVALID_STATE",
    )


@case("RT-09", "RT", "离线设备按队列策略接收指令", "P1")
def test_rt_09(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/devices/{DEV_GW_0001_OFFLINE}/commands",
            {
                "service": "reboot",
                "params": {"delay": 0},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-offline-{RUN_ID}",
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    command_id = body.get("commandId")
    check(bool(command_id), f"缺少 commandId: {body}")
    # 清理：离线指令取消，避免占用后续队列
    ctx.client.post(
        f"/v1/devices/{DEV_GW_0001_OFFLINE}/commands/{command_id}/cancel",
        token=ctx.tokens["admin"],
    )


@case("RT-10", "RT", "属性读取", "P1")
def test_rt_10(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get(f"/v1/devices/{DEV_CAM_0001}/properties", token=ctx.tokens["admin"]), 200
    )
    check(str(body.get("deviceId")) == DEV_CAM_0001, f"deviceId 不符: {body}")
    check(isinstance(body.get("values"), dict), f"values 应为对象: {body}")
    check(isinstance(body.get("epoch"), int), f"epoch 应为整数: {body}")


@case("RT-11", "RT", "属性写入生成指令", "P1")
def test_rt_11(ctx: Context) -> None:
    body = expect_status(
        ctx.client.put(
            f"/v1/devices/{DEV_CAM_0001}/properties",
            {"values": {"video.bitrate": 2048}, "idempotencyKey": f"e2e-prop-{RUN_ID}"},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("service") == "write_properties", f"service 不符: {body}")
    check(body.get("params") == {"video.bitrate": 2048}, f"params 不符: {body}")


@case("RT-12", "RT", "服务调用生成指令", "P1")
def test_rt_12(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            f"/v1/devices/{DEV_CAM_0001}/services/ptz.move",
            {"params": {"pan": 45}, "timeoutMs": 5000},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("service") == "ptz.move", f"service 不符: {body}")


@case("RT-13", "RT", "事件查询（遥测）")
def test_rt_13(ctx: Context) -> None:
    now = utc_now()
    body = expect_status(
        ctx.client.get(
            f"/v1/devices/{DEV_CAM_0001}/events"
            f"?from={iso_z(now - timedelta(days=1))}&to={iso_z(now)}&limit=10",
            token=ctx.tokens["admin"],
        ),
        200,
    )
    items = body.get("items") or []
    check(len(items) > 0, f"事件查询结果为空: {body}")
    check(body.get("partial") is False, f"单 Cell 查询不应 partial: {body}")
    first = items[0]
    check(bool(first.get("eventId")), f"缺少 eventId: {first}")
    check(first.get("eventType") == "telemetry", f"eventType 应为 telemetry: {first}")
    check(isinstance(first.get("payload"), dict), f"payload 应为对象: {first}")


@case("RT-14", "RT", "事件查询非法时间范围", "P2")
def test_rt_14(ctx: Context) -> None:
    now = utc_now()
    expect_error(
        ctx.client.get(
            f"/v1/devices/{DEV_CAM_0001}/events"
            f"?from={iso_z(now)}&to={iso_z(now - timedelta(hours=1))}",
            token=ctx.tokens["admin"],
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("RT-15", "RT", "告警列表")
def test_rt_15(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/v1/alarms?limit=50", token=ctx.tokens["admin"]), 200)
    items = body.get("items") or []
    check(len(items) >= 8, f"种子告警应不少于 8 条，实际 {len(items)}")
    ctx.state.put("alarmIds", [item["alarmId"] for item in items])


@case("RT-16", "RT", "告警确认")
def test_rt_16(ctx: Context) -> None:
    alarm_id = ctx.state.need("alarmIds")[0]
    body = expect_status(
        ctx.client.patch(f"/v1/alarms/{alarm_id}", {"action": "ack"}, token=ctx.tokens["admin"]),
        200,
    )
    check(body.get("state") == "ACKED", f"确认后状态应为 ACKED: {body}")


@case("RT-17", "RT", "告警静默缺少 until 被拒绝", "P1")
def test_rt_17(ctx: Context) -> None:
    alarm_id = ctx.state.need("alarmIds")[1]
    expect_error(
        ctx.client.patch(
            f"/v1/alarms/{alarm_id}", {"action": "silence"}, token=ctx.tokens["admin"]
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("RT-18", "RT", "告警静默", "P1")
def test_rt_18(ctx: Context) -> None:
    alarm_id = ctx.state.need("alarmIds")[1]
    until = iso_z(utc_now() + timedelta(hours=1))
    body = expect_status(
        ctx.client.patch(
            f"/v1/alarms/{alarm_id}",
            {"action": "silence", "reason": "e2e", "until": until},
            token=ctx.tokens["admin"],
        ),
        200,
    )
    check(body.get("state") == "SUPPRESSED", f"静默后状态应为 SUPPRESSED: {body}")
    check(bool(body.get("suppressedUntil")), f"缺少 suppressedUntil: {body}")


@case("RT-19", "RT", "创建订阅", "P1")
def test_rt_19(ctx: Context) -> None:
    body = expect_status(
        ctx.client.post(
            "/v1/subscriptions",
            {
                "filter": {
                    "deviceTypes": ["sensor"],
                    "siteIds": [seeded_id("site:hospital-a")],
                    "deviceIds": [DEV_TH_0001],
                    "eventTypes": ["telemetry"],
                    "levels": ["info"],
                },
                "target": {
                    "type": "mqtt",
                    "topic": f"iov/std/e2e-{RUN_ID}",
                    "qos": 1,
                    "broker": {
                        "host": "emqx",
                        "port": 1883,
                        "clientId": f"e2e-northbound-{RUN_ID}",
                    },
                },
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(bool(body.get("subscriptionId")), f"缺少 subscriptionId: {body}")
    target = body.get("target") or {}
    check(target.get("type") == "mqtt", f"target 不符: {body}")
    check(target.get("qos") == 1, f"MQTT QoS 未回显: {body}")
    check((target.get("broker") or {}).get("host") == "emqx", f"broker 未回显: {body}")
    filter_ = body.get("filter") or {}
    check(filter_.get("deviceTypes") == ["sensor"], f"deviceTypes 未回显: {body}")
    check(filter_.get("siteIds") == [seeded_id("site:hospital-a")], f"siteIds 未回显: {body}")
    check(filter_.get("deviceIds") == [DEV_TH_0001], f"deviceIds 未回显: {body}")
    ctx.state.put("subscriptionId", body["subscriptionId"])


@case("RT-20", "RT", "查询并删除订阅", "P1")
def test_rt_20(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    subscription_id = str(ctx.state.need("subscriptionId"))
    listed = expect_status(client.get("/v1/subscriptions", token=token), 200)
    ids = {str(item.get("subscriptionId")) for item in listed.get("items") or []}
    check(subscription_id in ids, f"订阅列表未包含新订阅: {listed}")
    deleted = client.delete(f"/v1/subscriptions/{subscription_id}", token=token)
    check(deleted.status == 204, f"删除订阅应返回 204，实际 {deleted.status}")
    after = expect_status(client.get("/v1/subscriptions", token=token), 200)
    ids_after = {str(item.get("subscriptionId")) for item in after.get("items") or []}
    check(subscription_id not in ids_after, "删除后订阅仍存在")


@case("RT-22", "RT", "MQTT 订阅目标与过滤配置校验", "P1")
def test_rt_22(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    invalid_targets = [
        {"type": "mqtt"},
        {"type": "mqtt", "topic": "iov/e2e/invalid", "qos": 3},
        {"type": "mqtt", "topic": "iov/e2e/invalid", "broker": {"host": ""}},
        {
            "type": "mqtt",
            "topic": "iov/e2e/invalid",
            "broker": {
                "host": "emqx",
                "tls": {"clientCertFile": "/tmp/client.crt"},
            },
        },
    ]
    for target in invalid_targets:
        body = expect_status(
            client.post("/v1/subscriptions", {"filter": {}, "target": target}, token=token),
            400,
        )
        check(bool(body.get("message")), f"非法 MQTT 目标未返回校验错误: {body}")

    created = expect_status(
        client.post(
            "/v1/subscriptions",
            {
                "filter": {
                    "deviceTypes": ["sensor"],
                    "siteIds": [seeded_id("site:hospital-a")],
                },
                "target": {
                    "type": "mqtt",
                    "topic": f"iov/e2e/filter-{RUN_ID}",
                    "qos": 2,
                    "broker": {
                        "host": "emqx",
                        "port": 1883,
                        "username": "iov-ingest-bridge",
                        "passwordEnv": "IOV_MQTT_BRIDGE_PASSWORD",
                    },
                },
            },
            token=token,
        ),
        201,
    )
    target = created.get("target") or {}
    check(target.get("qos") == 2, f"QoS 未回显: {created}")
    check(
        (target.get("broker") or {}).get("passwordEnv") == "IOV_MQTT_BRIDGE_PASSWORD",
        f"凭据引用未回显: {created}",
    )
    deleted = client.delete(f"/v1/subscriptions/{created['subscriptionId']}", token=token)
    check(deleted.status == 204, f"删除订阅应返回 204，实际 {deleted.status}")


@case("RT-23", "RT", "事件 DLQ 列表、详情与租户隔离", "P1")
def test_rt_23(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    dlq_id = seeded_id("dlq:1")
    # 死信表会随重复联调累积，列表按 ts 倒序且分页有限，按 reason 过滤定位种子死信
    listed = expect_status(
        ctx.client.get("/v1/event-dlq?limit=50&reason=MAP_ENUM_UNKNOWN", token=token), 200
    )
    items = listed.get("items") or []
    item = next((row for row in items if str(row.get("dlqId")) == dlq_id), None)
    check(item is not None, f"DLQ 列表未包含种子死信: {listed}")
    for field in ("dlqId", "tenantId", "reason", "status", "retryCount", "maxRetry", "ts"):
        check(field in item, f"DLQ 列表缺少字段 {field}: {item}")
    check(item.get("reason") == "MAP_ENUM_UNKNOWN", f"DLQ reason 不符: {item}")
    check(item.get("status") == "PENDING", f"DLQ 初始状态应为 PENDING: {item}")

    detail = expect_status(ctx.client.get(f"/v1/event-dlq/{dlq_id}", token=token), 200)
    check(str(detail.get("dlqId")) == dlq_id, f"DLQ 详情不符: {detail}")
    expect_error(
        ctx.client.get(f"/v1/event-dlq/{uuid.uuid4()}", token=token),
        404,
        "DLQ_NOT_FOUND",
    )

    pilot = expect_status(
        ctx.client.get("/v1/event-dlq", token=token, tenant=PILOT_TENANT), 200
    )
    check(not (pilot.get("items") or []), f"DLQ 跨租户查询不应返回数据: {pilot}")


@case("RT-24", "RT", "事件 DLQ 重放权限、不可重放与批量校验", "P1")
def test_rt_24(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    dlq_id = seeded_id("dlq:1")
    readonly_list = expect_status(
        ctx.client.get("/v1/event-dlq", token=ctx.tokens["readonly"]), 200
    )
    check(bool(readonly_list.get("items")), f"只读角色应可查询 DLQ: {readonly_list}")
    expect_error(
        ctx.client.post(f"/v1/event-dlq/{dlq_id}/replay", token=ctx.tokens["readonly"]),
        403,
        "FORBIDDEN",
    )
    expect_error(
        ctx.client.post(f"/v1/event-dlq/{dlq_id}/replay", token=token),
        409,
        "DLQ_NOT_REPLAYABLE",
    )

    batch = expect_status(
        ctx.client.post("/v1/event-dlq/replay", {"dlqIds": [dlq_id]}, token=token), 200
    )
    check(
        batch.get("requested") == 1
        and batch.get("replayed") == 0
        and batch.get("failed") == 1,
        f"批量重放统计不符: {batch}",
    )
    items = batch.get("items") or [{}]
    check(
        (items[0].get("error") or {}).get("code") == "DLQ_NOT_REPLAYABLE",
        f"批量重放错误码不符: {batch}",
    )
    expect_status(
        ctx.client.post("/v1/event-dlq/replay", {"dlqIds": []}, token=token),
        400,
    )


@case("RT-21", "RT", "运营侧回执接口、权限与超时状态")
def test_rt_21(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    created = expect_status(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands",
            {
                "service": "ptz.move",
                "params": {"pan": 10},
                "timeoutMs": 5000,
                "idempotencyKey": f"e2e-gateway-reply-{RUN_ID}",
            },
            token=token,
        ),
        201,
    )
    command_id = str(created["commandId"])
    accepted = expect_status(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/replies",
            {"state": "accepted", "replyId": f"gateway-accepted-{RUN_ID}"},
            token=token,
        ),
        200,
    )
    check(accepted.get("state") == "ACKED", f"网关回执应推进到 ACKED: {accepted}")
    expect_error(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/replies",
            {"state": "accepted"},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )
    timeout = expect_status(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/replies",
            {"state": "timeout"},
            token=token,
        ),
        200,
    )
    check(timeout.get("state") == "TIMEOUT", f"timeout 回执应进入 TIMEOUT: {timeout}")
    late = expect_status(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/replies",
            {"state": "succeeded"},
            token=token,
        ),
        200,
    )
    check(
        late.get("lateReply") is True and late.get("state") == "TIMEOUT",
        f"TIMEOUT 后回执应迟到且不改终态: {late}",
    )
    expect_error(
        client.post(
            f"/v1/devices/{DEV_CAM_0001}/commands/{command_id}/replies",
            {"commandId": str(uuid.uuid4()), "state": "accepted"},
            token=token,
        ),
        400,
        "CMD_REPLY_INVALID",
    )


# ---------------------------------------------------------------------------
# 用例：管理域
# ---------------------------------------------------------------------------


@case("ADM-01", "ADM", "租户列表", "P1")
def test_adm_01(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/v1/tenants", token=ctx.tokens["admin"]), 200)
    ids = {str(item.get("tenantId")) for item in body.get("items") or []}
    check({DEMO_TENANT, PILOT_TENANT}.issubset(ids), f"租户列表不完整: {ids}")


@case("ADM-02", "ADM", "租户详情与配额", "P1")
def test_adm_02(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get(f"/v1/tenants/{DEMO_TENANT}", token=ctx.tokens["admin"]), 200
    )
    quotas = body.get("quotas") or {}
    for name in ("devices", "connections", "qps", "storageBytes", "commands"):
        check(name in quotas, f"配额缺少 {name}: {quotas}")


@case("ADM-03", "ADM", "非平台管理员跨租户查询被拒绝")
def test_adm_03(ctx: Context) -> None:
    expect_error(
        ctx.client.get(f"/v1/tenants/{PILOT_TENANT}", token=ctx.tokens["tenant_admin"]),
        403,
        "TENANT_MISMATCH",
    )


@case("ADM-04", "ADM", "审计日志查询", "P1")
def test_adm_04(ctx: Context) -> None:
    body = expect_status(
        ctx.client.get("/v1/audit-logs?limit=5", token=ctx.tokens["admin"]), 200
    )
    items = body.get("items") or []
    check(len(items) > 0, f"审计日志为空: {body}")
    first = items[0]
    for name in ("auditId", "actor", "action", "hash", "prevHash", "ts"):
        check(name in first, f"审计记录缺少 {name}: {first}")
    check(bool(body.get("nextCursor")), f"审计分页缺少 nextCursor: {body}")


@case("ADM-05", "ADM", "审计日志游标分页", "P1")
def test_adm_05(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    first = expect_status(client.get("/v1/audit-logs?limit=3", token=token), 200)
    cursor = first.get("nextCursor")
    check(bool(cursor), f"第一页缺少 nextCursor: {first}")
    second = expect_status(client.get(f"/v1/audit-logs?limit=3&cursor={cursor}", token=token), 200)
    ids1 = {str(item.get("auditId")) for item in first.get("items") or []}
    ids2 = {str(item.get("auditId")) for item in second.get("items") or []}
    check(not (ids1 & ids2), "审计分页出现重复记录")


@case("ADM-06", "ADM", "异步导出遥测数据", "P1")
def test_adm_06(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    now = utc_now()
    created = expect_status(
        ctx.client.post(
            "/v1/exports",
            {
                "dataType": "telemetry",
                "format": "json",
                "fromTime": iso_z(now - timedelta(days=2)),
                "toTime": iso_z(now),
                "deviceIds": [],
            },
            token=token,
        ),
        201,
    )
    task_id = created.get("taskId")
    check(bool(task_id), f"缺少 taskId: {created}")
    final = poll_task(ctx.client, f"/v1/exports/{task_id}", token)
    check(final.get("status") == "COMPLETED", f"导出任务未完成: {final}")
    check(int(final.get("rowCount") or 0) > 0, f"导出行数应大于 0: {final}")
    check(bool(final.get("downloadUrl")), f"缺少 downloadUrl: {final}")
    ctx.state.put("telemetryExportId", task_id)


@case("ADM-07", "ADM", "导出任务列表与详情", "P1")
def test_adm_07(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    task_id = str(ctx.state.need("telemetryExportId"))
    listed = expect_status(client.get("/v1/exports?limit=20", token=token), 200)
    ids = {str(item.get("taskId")) for item in listed.get("items") or []}
    check(task_id in ids, f"导出列表未包含任务: {listed}")
    detail = expect_status(client.get(f"/v1/exports/{task_id}", token=token), 200)
    check(detail.get("status") == "COMPLETED", f"导出详情状态不符: {detail}")


@case("ADM-08", "ADM", "非法导出类型", "P2")
def test_adm_08(ctx: Context) -> None:
    now = utc_now()
    expect_error(
        ctx.client.post(
            "/v1/exports",
            {
                "dataType": "not-exist",
                "format": "json",
                "fromTime": iso_z(now - timedelta(days=1)),
                "toTime": iso_z(now),
            },
            token=ctx.tokens["admin"],
        ),
        400,
        "INVALID_ARGUMENT",
    )


@case("CAT-21", "CAT", "设备标签编辑与删除", "P1")
def test_cat_21(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    device_id = str(uuid.uuid4())
    body = expect_status(
        ctx.client.post(
            "/v1/devices",
            {
                "deviceId": device_id,
                "deviceKey": f"e2e-tag-crud-{RUN_ID}",
                "driverId": DRIVER_ONVIF,
                "modelId": ctx.state.need("deviceModelId"),
            },
            token=token,
        ),
        201,
    )
    check(str(body.get("deviceId")) == device_id, f"设备创建返回不符: {body}")
    try:
        added_response = ctx.client.post(
            f"/v1/devices/{device_id}/tags", {"key": "e2e-tag", "value": "v1"}, token=token
        )
        check(
            added_response.status == 200,
            f"新增标签期望 200，实际 {added_response.status}: {added_response.snippet()}",
        )
        added = added_response.json
        check(
            isinstance(added, list)
            and any(item.get("key") == "e2e-tag" and item.get("value") == "v1" for item in added),
            f"新增标签未回显: {added}",
        )
        updated_response = ctx.client.put(
            f"/v1/devices/{device_id}/tags/e2e-tag", {"value": "v2"}, token=token
        )
        check(
            updated_response.status == 200,
            f"编辑标签期望 200，实际 {updated_response.status}: {updated_response.snippet()}",
        )
        updated = updated_response.json
        check(
            any(item.get("key") == "e2e-tag" and item.get("value") == "v2" for item in updated),
            f"标签编辑未生效: {updated}",
        )
        removed_response = ctx.client.delete(
            f"/v1/devices/{device_id}/tags/e2e-tag", token=token
        )
        check(
            removed_response.status == 200,
            f"删除标签期望 200，实际 {removed_response.status}: {removed_response.snippet()}",
        )
        removed = removed_response.json
        check(
            all(item.get("key") != "e2e-tag" for item in removed),
            f"标签删除未生效: {removed}",
        )
        expect_error(
            ctx.client.delete(f"/v1/devices/{device_id}/tags/e2e-tag", token=token),
            404,
            "TAG_NOT_FOUND",
        )
    finally:
        ctx.client.delete(f"/v1/devices/{device_id}", token=token)


@case("CAT-22", "CAT", "厂商与设备型号删除及引用约束", "P1")
def test_cat_22(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    vendor = expect_status(
        ctx.client.post("/v1/vendors", {"name": f"E2E 删除厂商 {RUN_ID}"}, token=token), 201
    )
    vendor_id = str(vendor["vendorId"])
    model = expect_status(
        ctx.client.post(
            "/v1/device-models",
            {
                "vendorId": vendor_id,
                "name": f"E2E 删除型号 {RUN_ID}",
                "deviceType": "camera",
                "protocol": "RTSP",
                "modelVersion": "1.0.0",
            },
            token=token,
        ),
        201,
    )
    model_id = str(model["modelId"])
    expect_error(
        ctx.client.delete(f"/v1/vendors/{vendor_id}", token=token), 409, "VENDOR_IN_USE"
    )
    device_id = str(uuid.uuid4())
    expect_status(
        ctx.client.post(
            "/v1/devices",
            {
                "deviceId": device_id,
                "deviceKey": f"e2e-delete-ref-{RUN_ID}",
                "driverId": DRIVER_ONVIF,
                "modelId": model_id,
            },
            token=token,
        ),
        201,
    )
    expect_error(
        ctx.client.delete(f"/v1/device-models/{model_id}", token=token),
        409,
        "DEVICE_MODEL_IN_USE",
    )
    expect_status(ctx.client.delete(f"/v1/devices/{device_id}", token=token), 200)
    expect_status(ctx.client.delete(f"/v1/device-models/{model_id}", token=token), 204)
    expect_status(ctx.client.delete(f"/v1/vendors/{vendor_id}", token=token), 204)
    listed = expect_status(ctx.client.get("/v1/vendors?limit=200", token=token), 200)
    check(
        all(str(item.get("vendorId")) != vendor_id for item in listed.get("items") or []),
        "删除后厂商仍在列表",
    )


@case("GOV-12", "GOV", "物模型草稿删除与已发布拒绝", "P1")
def test_gov_12(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    model_key = f"e2e.delete.model.{RUN_ID}"
    expect_status(
        ctx.client.post(
            "/v1/models",
            {
                "modelId": model_key,
                "productKey": f"e2edel{RUN_ID.replace('-', '')[:10]}",
                "modelVersion": "1.0.0",
                "schemaVersion": "1.0.0",
                "properties": [],
                "events": [],
                "services": [],
            },
            token=token,
        ),
        201,
    )
    expect_status(ctx.client.delete(f"/v1/models/{model_key}", token=token), 204)
    listed = expect_status(ctx.client.get("/v1/models?limit=200", token=token), 200)
    check(
        all(str(item.get("modelId")) != model_key for item in listed.get("items") or []),
        "删除后物模型仍在列表",
    )
    published = next(
        (item for item in listed.get("items") or [] if item.get("status") == "PUBLISHED"), None
    )
    check(published is not None, "缺少已发布物模型用于校验")
    expect_error(
        ctx.client.delete(f"/v1/models/{published['modelId']}", token=token),
        409,
        "MODEL_IN_USE",
    )


@case("ADM-09", "ADM", "导出任务取消与删除", "P1")
def test_adm_09(ctx: Context) -> None:
    client = ctx.client
    token = ctx.tokens["admin"]
    now = utc_now()
    canceled_id = ""
    for _ in range(3):
        task = expect_status(
            client.post(
                "/v1/exports",
                {
                    "dataType": "devices",
                    "format": "json",
                    "fromTime": iso_z(now - timedelta(days=1)),
                    "toTime": iso_z(now),
                    "deviceIds": [],
                },
                token=token,
            ),
            201,
        )
        task_id = str(task["taskId"])
        response = client.post(f"/v1/exports/{task_id}/cancel", token=token)
        if response.status == 200:
            check(response.json.get("status") == "CANCELED", f"取消后状态不符: {response.snippet()}")
            canceled_id = task_id
            break
        # 后台任务已先完成时删除后重试，保证用例确定性
        client.delete(f"/v1/exports/{task_id}", token=token)
    check(bool(canceled_id), "未能在任务完成前完成取消（重试 3 次）")
    expect_status(client.delete(f"/v1/exports/{canceled_id}", token=token), 204)
    expect_error(client.get(f"/v1/exports/{canceled_id}", token=token), 404, "EXPORT_NOT_FOUND")


# ---------------------------------------------------------------------------
# 用例：业务系统反向推送 Webhook（北向入站）
# ---------------------------------------------------------------------------


@case("INB-01", "INB", "注册入站 Webhook 回调配置")
def test_inb_01(ctx: Context) -> None:
    token = ctx.tokens["tenant_admin"]
    name = f"e2e-inbound-{RUN_ID}"
    secret = "e2e-inbound-secret-0001"
    created = expect_status(
        ctx.client.post(
            "/v1/inbound-webhooks",
            {
                "name": name,
                "description": "e2e inbound webhook",
                "secret": secret,
                "clockSkewS": 300,
            },
            token=token,
        ),
        201,
    )
    check(bool(created.get("webhookId")), f"缺少 webhookId: {created}")
    check(created.get("endpoint") == f"/v1/inbound-webhooks/{created['webhookId']}/events",
          f"endpoint 不符: {created.get('endpoint')}")
    check(created.get("status") == "ACTIVE", f"初始状态应为 ACTIVE: {created}")
    ctx.state.put("inboundWebhookId", created["webhookId"])
    ctx.state.put("inboundSecret", secret)
    expect_error(
        ctx.client.post(
            "/v1/inbound-webhooks",
            {"name": name, "secret": secret},
            token=token,
        ),
        409,
        "INBOUND_WEBHOOK_NAME_CONFLICT",
    )
    listed = expect_status(ctx.client.get("/v1/inbound-webhooks", token=token), 200)
    check(
        created["webhookId"] in {str(item.get("webhookId")) for item in listed.get("items") or []},
        f"回调配置列表未包含新建项: {listed}",
    )


@case("INB-02", "INB", "签名入站受理与重复投递幂等")
def test_inb_02(ctx: Context) -> None:
    webhook_id = str(ctx.state.need("inboundWebhookId"))
    secret = str(ctx.state.need("inboundSecret"))
    path = f"/v1/inbound-webhooks/{webhook_id}/events"
    payload = {
        "eventType": "business.order.approved",
        "idempotencyKey": f"e2e-order-{RUN_ID}",
        "data": {"orderId": "SO-1001", "approved": True},
    }
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    timestamp = str(int(time.time()))
    nonce = secrets.token_hex(12)
    headers = {
        "X-IOV-Timestamp": timestamp,
        "X-IOV-Nonce": nonce,
        "X-IOV-Signature": inbound_signature(secret, "POST", path, timestamp, nonce, raw),
    }
    first = expect_status(ctx.client.post(path, body=payload, headers=headers), 201)
    check(bool(first.get("deliveryId")), f"缺少 deliveryId: {first}")
    check(first.get("duplicate") is False, f"首次投递不应标记重复: {first}")
    check(first.get("status") == "ACCEPTED", f"处理状态异常: {first}")
    check(first.get("idempotencyKey") == payload["idempotencyKey"], f"幂等键回显异常: {first}")

    again = expect_status(ctx.client.post(path, body=payload, headers=headers), 200)
    check(again.get("duplicate") is True, f"重复投递应标记 duplicate: {again}")
    check(
        again.get("deliveryId") == first.get("deliveryId"),
        f"重复投递应返回同一结果: {first} vs {again}",
    )
    ctx.state.put("inboundDeliveryId", first["deliveryId"])
    ctx.state.put("inboundNonce", nonce)


@case("INB-03", "INB", "同幂等键不同报文返回冲突", "P1")
def test_inb_03(ctx: Context) -> None:
    webhook_id = str(ctx.state.need("inboundWebhookId"))
    secret = str(ctx.state.need("inboundSecret"))
    path = f"/v1/inbound-webhooks/{webhook_id}/events"
    payload = {
        "eventType": "business.order.approved",
        "idempotencyKey": f"e2e-order-{RUN_ID}",
        "data": {"orderId": "SO-1001", "approved": False},
    }
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    timestamp = str(int(time.time()))
    nonce = secrets.token_hex(12)
    headers = {
        "X-IOV-Timestamp": timestamp,
        "X-IOV-Nonce": nonce,
        "X-IOV-Signature": inbound_signature(secret, "POST", path, timestamp, nonce, raw),
    }
    expect_error(
        ctx.client.post(path, body=payload, headers=headers),
        409,
        "INBOUND_IDEMPOTENCY_CONFLICT",
    )


@case("INB-04", "INB", "签名、时间窗、nonce 与幂等键校验", "P1")
def test_inb_04(ctx: Context) -> None:
    webhook_id = str(ctx.state.need("inboundWebhookId"))
    secret = str(ctx.state.need("inboundSecret"))
    path = f"/v1/inbound-webhooks/{webhook_id}/events"

    # 错误签名
    payload = {"eventType": "business.order.approved", "idempotencyKey": f"bad-sign-{RUN_ID}"}
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    timestamp = str(int(time.time()))
    nonce = secrets.token_hex(12)
    expect_error(
        ctx.client.post(
            path,
            body=payload,
            headers={
                "X-IOV-Timestamp": timestamp,
                "X-IOV-Nonce": nonce,
                "X-IOV-Signature": "0" * 64,
            },
        ),
        401,
        "INBOUND_SIGNATURE_INVALID",
    )

    # 超出时间窗
    expired = str(int(time.time()) - 3600)
    nonce = secrets.token_hex(12)
    expect_error(
        ctx.client.post(
            path,
            body=payload,
            headers={
                "X-IOV-Timestamp": expired,
                "X-IOV-Nonce": nonce,
                "X-IOV-Signature": inbound_signature(
                    secret, "POST", path, expired, nonce, raw
                ),
            },
        ),
        401,
        "INBOUND_TIMESTAMP_INVALID",
    )

    # 复用已消费的 nonce
    replay_nonce = str(ctx.state.need("inboundNonce"))
    replay_payload = {
        "eventType": "business.order.approved",
        "idempotencyKey": f"replay-{RUN_ID}",
    }
    replay_raw = json.dumps(replay_payload, ensure_ascii=False).encode("utf-8")
    replay_ts = str(int(time.time()))
    expect_error(
        ctx.client.post(
            path,
            body=replay_payload,
            headers={
                "X-IOV-Timestamp": replay_ts,
                "X-IOV-Nonce": replay_nonce,
                "X-IOV-Signature": inbound_signature(
                    secret, "POST", path, replay_ts, replay_nonce, replay_raw
                ),
            },
        ),
        401,
        "INBOUND_REPLAY_DETECTED",
    )

    # 缺少幂等键
    missing_payload = {"eventType": "business.order.approved", "data": {"orderId": "SO-1002"}}
    missing_raw = json.dumps(missing_payload, ensure_ascii=False).encode("utf-8")
    missing_ts = str(int(time.time()))
    missing_nonce = secrets.token_hex(12)
    expect_error(
        ctx.client.post(
            path,
            body=missing_payload,
            headers={
                "X-IOV-Timestamp": missing_ts,
                "X-IOV-Nonce": missing_nonce,
                "X-IOV-Signature": inbound_signature(
                    secret, "POST", path, missing_ts, missing_nonce, missing_raw
                ),
            },
        ),
        400,
        "INBOUND_IDEMPOTENCY_KEY_REQUIRED",
    )


@case("INB-05", "INB", "投递结果查询与租户隔离", "P1")
def test_inb_05(ctx: Context) -> None:
    webhook_id = str(ctx.state.need("inboundWebhookId"))
    delivery_id = str(ctx.state.need("inboundDeliveryId"))
    tenant_token = ctx.tokens["tenant_admin"]
    listed = expect_status(
        ctx.client.get(
            f"/v1/inbound-webhooks/{webhook_id}/deliveries?limit=20", token=tenant_token
        ),
        200,
    )
    item = next(
        (row for row in listed.get("items") or [] if str(row.get("deliveryId")) == delivery_id),
        None,
    )
    check(item is not None, f"投递结果列表未包含 deliveryId: {listed}")
    check(item.get("status") == "ACCEPTED", f"列表处理状态异常: {item}")
    detail = expect_status(
        ctx.client.get(
            f"/v1/inbound-webhooks/{webhook_id}/deliveries/{delivery_id}", token=tenant_token
        ),
        200,
    )
    check(detail.get("deliveryId") == delivery_id, f"投递详情不符: {detail}")
    expect_error(
        ctx.client.get(
            f"/v1/inbound-webhooks/{webhook_id}/deliveries/{uuid.uuid4()}", token=tenant_token
        ),
        404,
        "INBOUND_DELIVERY_NOT_FOUND",
    )
    expect_error(
        ctx.client.get(f"/v1/inbound-webhooks/{uuid.uuid4()}/deliveries", token=tenant_token),
        404,
        "INBOUND_WEBHOOK_NOT_FOUND",
    )
    # 只读角色可查询，不能创建
    expect_status(
        ctx.client.get("/v1/inbound-webhooks", token=ctx.tokens["readonly"]), 200
    )
    expect_error(
        ctx.client.post(
            "/v1/inbound-webhooks",
            {"name": f"e2e-inbound-{RUN_ID}", "secret": "e2e-inbound-secret-0001"},
            token=ctx.tokens["readonly"],
        ),
        403,
        "FORBIDDEN",
    )


@case("INB-06", "INB", "停用、删除与未知回调配置", "P1")
def test_inb_06(ctx: Context) -> None:
    webhook_id = str(ctx.state.need("inboundWebhookId"))
    secret = str(ctx.state.need("inboundSecret"))
    token = ctx.tokens["tenant_admin"]
    path = f"/v1/inbound-webhooks/{webhook_id}/events"

    disabled = expect_status(
        ctx.client.patch(
            f"/v1/inbound-webhooks/{webhook_id}", {"status": "DISABLED"}, token=token
        ),
        200,
    )
    check(disabled.get("status") == "DISABLED", f"停用状态未生效: {disabled}")

    payload = {
        "eventType": "business.order.approved",
        "idempotencyKey": f"disabled-{RUN_ID}",
    }
    raw = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    timestamp = str(int(time.time()))
    nonce = secrets.token_hex(12)
    headers = {
        "X-IOV-Timestamp": timestamp,
        "X-IOV-Nonce": nonce,
        "X-IOV-Signature": inbound_signature(secret, "POST", path, timestamp, nonce, raw),
    }
    expect_error(
        ctx.client.post(path, body=payload, headers=headers),
        403,
        "INBOUND_WEBHOOK_DISABLED",
    )

    expect_status(
        ctx.client.delete(f"/v1/inbound-webhooks/{webhook_id}", token=token), 204
    )
    expect_error(
        ctx.client.get(f"/v1/inbound-webhooks/{webhook_id}", token=token),
        404,
        "INBOUND_WEBHOOK_NOT_FOUND",
    )
    expect_error(
        ctx.client.post(path, body=payload, headers=headers),
        404,
        "INBOUND_WEBHOOK_NOT_FOUND",
    )


# ---------------------------------------------------------------------------
# 用例：统一错误与契约
# ---------------------------------------------------------------------------


@case("ERR-01", "ERR", "请求体校验失败统一错误体")
def test_err_01(ctx: Context) -> None:
    body = expect_error(
        ctx.client.post("/v1/vendors", {}, token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )
    errors = (body.get("details") or {}).get("errors")
    check(bool(errors), f"details.errors 为空: {body}")


@case("ERR-02", "ERR", "分页参数越界", "P1")
def test_err_02(ctx: Context) -> None:
    expect_error(
        ctx.client.get("/v1/vendors?limit=0", token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )


@case("ERR-03", "ERR", "设备不存在")
def test_err_03(ctx: Context) -> None:
    expect_error(
        ctx.client.get(f"/v1/devices/{uuid.uuid4()}", token=ctx.tokens["admin"]),
        404,
        "DEV_NOT_FOUND",
    )


@case("ERR-04", "ERR", "非法 UUID 路径参数", "P1")
def test_err_04(ctx: Context) -> None:
    expect_error(
        ctx.client.get("/v1/devices/not-a-uuid", token=ctx.tokens["admin"]),
        400,
        "INVALID_ARGUMENT",
    )


@case("ERR-05", "ERR", "错误体字段集合固定", "P1")
def test_err_05(ctx: Context) -> None:
    response = ctx.client.get(f"/v1/devices/{uuid.uuid4()}", token=ctx.tokens["admin"])
    body = expect_status(response, 404)
    check(
        set(body.keys()) == {"code", "message", "requestId", "details"},
        f"错误体字段集合不符: {sorted(body.keys())}",
    )


# ---------------------------------------------------------------------------
# 用例：北向实时通道（WebSocket / SSE / gRPC）
# ---------------------------------------------------------------------------


@case("NB-01", "NB", "北向实时通道状态与 gRPC 端口")
def test_nb_01(ctx: Context) -> None:
    body = expect_status(ctx.client.get("/v1/streams/status", token=ctx.tokens["admin"]), 200)
    channels = body.get("channels") or {}
    check(channels.get("websocket") is True, f"WebSocket 通道未启用: {body}")
    check(channels.get("sse") is True, f"SSE 通道未启用: {body}")
    check(channels.get("grpc") is True, f"gRPC 通道未启用: {body}")
    check((body.get("grpc") or {}).get("running") is True, f"gRPC 未运行: {body}")
    parsed = parse.urlparse(ctx.client.base_url)
    host = parsed.hostname or "127.0.0.1"
    port = int(ctx.state.need("grpcPort"))
    with socket.create_connection((host, port), timeout=3):
        pass
    check(True, "北向 gRPC 端口可连接")


@case("NB-02", "NB", "实时通道鉴权与权限点", "P1")
def test_nb_02(ctx: Context) -> None:
    expect_error(ctx.client.get("/v1/streams/sse"), 401, "AUTH_INVALID_TOKEN")
    expect_error(
        ctx.client.get("/v1/streams/status", token=ctx.tokens["vendor"]),
        403,
        "FORBIDDEN",
    )
    expect_status(
        ctx.client.get("/v1/streams/status", token=ctx.tokens["readonly"]), 200
    )


@case("NB-03", "NB", "SSE 握手、过滤回显与 retry", "P1")
def test_nb_03(ctx: Context) -> None:
    token = ctx.tokens["admin"]
    url = (
        f"{ctx.client.base_url}/v1/streams/sse?"
        f"token={parse.quote(token)}&eventTypes=telemetry&levels=info"
    )
    response = sse_open(url)
    try:
        ready: dict[str, str] | None = None
        retry_seen = False
        for _ in range(6):
            event = sse_read_event(response)
            if not event:
                break
            if "retry" in event:
                retry_seen = True
            if event.get("event") == "ready":
                ready = event
                break
        check(ready is not None, "SSE 未返回 ready 事件")
        data = json.loads(ready["data"])
        check(bool(data.get("subscriptionId")), f"SSE ready 缺少 subscriptionId: {data}")
        check(
            (data.get("filter") or {}).get("eventTypes") == ["telemetry"],
            f"SSE 过滤条件未回显: {data}",
        )
        check(retry_seen, "SSE 未返回 retry 建议")
    finally:
        response.close()


@case("NB-04", "NB", "SSE 未认证拒绝", "P1")
def test_nb_04(ctx: Context) -> None:
    try:
        response = sse_open(f"{ctx.client.base_url}/v1/streams/sse")
    except error.HTTPError as exc:
        check(exc.code == 401, f"SSE 未认证应返回 401，实际 {exc.code}")
        return
    response.close()
    raise CaseError("SSE 未认证请求未被拒绝")


@case("NB-05", "NB", "WebSocket 订阅、心跳与重订阅", "P1")
def test_nb_05(ctx: Context) -> None:
    path = (
        f"/v1/streams/ws?token={parse.quote(ctx.tokens['admin'])}"
        "&eventTypes=telemetry&levels=info"
    )
    with WebSocketConnection(ctx.client.base_url, path) as ws:
        first = ws.recv_json()
        check(first.get("type") == "subscribed", f"WS 首帧不是 subscribed: {first}")
        check(bool(first.get("subscriptionId")), f"WS 缺少 subscriptionId: {first}")
        ws.send_json({"type": "ping", "ts": 123})
        pong: dict[str, Any] | None = None
        for _ in range(4):
            message = ws.recv_json()
            if message.get("type") == "pong":
                pong = message
                break
        check(pong is not None and pong.get("ts") == 123, f"WS 未返回 pong: {pong}")
        ws.send_json(
            {"type": "subscribe", "filter": {"eventTypes": ["alarm"], "levels": ["critical"]}}
        )
        resubscribed: dict[str, Any] | None = None
        for _ in range(4):
            message = ws.recv_json()
            if message.get("type") == "subscribed":
                resubscribed = message
                break
        check(
            resubscribed is not None
            and (resubscribed.get("filter") or {}).get("eventTypes") == ["alarm"],
            f"WS 重订阅未生效: {resubscribed}",
        )


@case("NB-06", "NB", "WebSocket 鉴权失败返回错误帧", "P1")
def test_nb_06(ctx: Context) -> None:
    with WebSocketConnection(ctx.client.base_url, "/v1/streams/ws") as ws:
        message = ws.recv_json()
    check(message.get("type") == "error", f"WS 未返回错误帧: {message}")
    check(
        (message.get("error") or {}).get("code") == "AUTH_INVALID_TOKEN",
        f"WS 错误码不符: {message}",
    )


@case("NB-07", "NB", "WebSocket 权限不足返回错误帧", "P1")
def test_nb_07(ctx: Context) -> None:
    path = f"/v1/streams/ws?token={parse.quote(ctx.tokens['vendor'])}"
    with WebSocketConnection(ctx.client.base_url, path) as ws:
        message = ws.recv_json()
    check(
        message.get("type") == "error"
        and (message.get("error") or {}).get("code") == "FORBIDDEN",
        f"WS 权限错误帧不符: {message}",
    )


# ---------------------------------------------------------------------------
# 执行器
# ---------------------------------------------------------------------------


def wait_ready(client: Client, seconds: int) -> None:
    deadline = time.time() + seconds
    last_error = ""
    while time.time() < deadline:
        try:
            response = client.get("/readyz")
            if response.status == 200:
                body = response.body()
                if body.get("status") == "ready":
                    return
                last_error = f"readyz={body}"
        except CaseError as exc:
            last_error = str(exc)
        time.sleep(2)
    raise SystemExit(f"后端在 {seconds}s 内未就绪: {last_error}")


def cleanup(ctx: Context) -> None:
    """尽力软删除测试设备，避免重复执行累积数据。"""
    for device_id in ctx.cleanup_devices:
        try:
            ctx.client.delete(f"/v1/devices/{device_id}", token=ctx.tokens["admin"])
        except CaseError:
            pass
    for gateway_id in ctx.cleanup_gateways:
        try:
            ctx.client.post(f"/v1/gateways/{gateway_id}/stop", token=ctx.tokens["admin"])
            ctx.client.delete(f"/v1/gateways/{gateway_id}", token=ctx.tokens["admin"])
        except CaseError:
            pass


def run(args: argparse.Namespace) -> int:
    client = Client(args.base_url, args.timeout)
    print(f"IOV-SDK E2E 开始 baseUrl={args.base_url} runId={RUN_ID}", flush=True)
    wait_ready(client, args.wait_ready)
    print("后端就绪，开始执行用例", flush=True)

    tokens = {
        "admin": make_jwt(
            tenant_id=DEMO_TENANT,
            roles=["platform_admin"],
            secret=args.jwt_secret,
            issuer=args.jwt_issuer,
            audience=args.jwt_audience,
            subject="e2e-admin",
        ),
        "tenant_admin": make_jwt(
            tenant_id=DEMO_TENANT,
            roles=["tenant_admin"],
            secret=args.jwt_secret,
            issuer=args.jwt_issuer,
            audience=args.jwt_audience,
            subject="e2e-tenant-admin",
        ),
        "pilot_admin": make_jwt(
            tenant_id=PILOT_TENANT,
            roles=["tenant_admin"],
            secret=args.jwt_secret,
            issuer=args.jwt_issuer,
            audience=args.jwt_audience,
            subject="e2e-pilot-admin",
        ),
        "readonly": make_jwt(
            tenant_id=DEMO_TENANT,
            roles=["readonly"],
            secret=args.jwt_secret,
            issuer=args.jwt_issuer,
            audience=args.jwt_audience,
            subject="e2e-readonly",
        ),
        "vendor": make_jwt(
            tenant_id=DEMO_TENANT,
            roles=["vendor"],
            secret=args.jwt_secret,
            issuer=args.jwt_issuer,
            audience=args.jwt_audience,
            subject="e2e-vendor",
        ),
    }
    state = State()
    state.put("issuer", args.jwt_issuer)
    state.put("audience", args.jwt_audience)
    state.put("grpcPort", args.grpc_port)
    ctx = Context(
        client=client,
        tokens=tokens,
        state=state,
        driver_signing_key=args.driver_signing_key,
    )

    results: list[CaseResult] = []
    started_at = time.time()
    for item in CASES:
        begin = time.time()
        status = "PASS"
        error_message: str | None = None
        try:
            item.fn(ctx)
        except CaseError as exc:
            status = "FAIL"
            error_message = str(exc)
        except Exception as exc:  # noqa: BLE001 - 用例隔离，记录堆栈末行
            status = "FAIL"
            error_message = f"{type(exc).__name__}: {exc}\n{traceback.format_exc(limit=3)}"
        elapsed = int((time.time() - begin) * 1000)
        results.append(
            CaseResult(item.case_id, item.group, item.title, item.priority, status, elapsed, error_message)
        )
        if status == "PASS":
            print(f"[PASS] {item.case_id} {item.title} ({elapsed}ms)", flush=True)
        else:
            print(f"[FAIL] {item.case_id} {item.title} ({elapsed}ms)\n       原因: {error_message}", flush=True)
            if args.fail_fast:
                break
    cleanup(ctx)

    passed = sum(1 for item in results if item.status == "PASS")
    failed = [item for item in results if item.status == "FAIL"]
    total = len(results)
    duration = round(time.time() - started_at, 1)

    print("\n================ E2E 汇总 ================", flush=True)
    print(
        f"总计 {total} | 通过 {passed} | 失败 {len(failed)} | 耗时 {duration}s",
        flush=True,
    )
    if failed:
        print("失败项:", flush=True)
        for item in failed:
            first_line = (item.error or "").splitlines()[0] if item.error else ""
            print(f" - {item.case_id} {item.title}: {first_line}", flush=True)

    if args.json_report:
        report = {
            "runId": RUN_ID,
            "baseUrl": args.base_url,
            "startedAt": utc_now().isoformat(),
            "summary": {
                "total": total,
                "passed": passed,
                "failed": len(failed),
                "durationSeconds": duration,
            },
            "cases": [
                {
                    "caseId": item.case_id,
                    "group": item.group,
                    "title": item.title,
                    "priority": item.priority,
                    "status": item.status,
                    "elapsedMs": item.elapsed_ms,
                    "error": item.error,
                }
                for item in results
            ],
        }
        with open(args.json_report, "w", encoding="utf-8") as handle:
            json.dump(report, handle, ensure_ascii=False, indent=2)
        print(f"JSON 报告已写入 {args.json_report}", flush=True)

    return 0 if not failed else 1


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="IOV-SDK 端到端自动化测试")
    parser.add_argument("--base-url", default="http://127.0.0.1:8081")
    parser.add_argument("--jwt-secret", default="iov-dev-jwt-hs256-secret-change-me-32bytes")
    parser.add_argument("--jwt-issuer", default="iov-dev")
    parser.add_argument("--jwt-audience", default="iov-console")
    parser.add_argument(
        "--driver-signing-key", default="iov-dev-driver-signing-key-change-me"
    )
    parser.add_argument("--wait-ready", type=int, default=180)
    parser.add_argument("--timeout", type=float, default=20.0)
    parser.add_argument("--grpc-port", type=int, default=9091)
    parser.add_argument("--json-report", default="")
    parser.add_argument("--fail-fast", action="store_true")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(run(parse_args(sys.argv[1:])))
