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
import secrets
import sys
import time
import traceback
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from typing import Any, Callable
from urllib import error, request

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
DEV_TH_0004_RETIRED = seeded_device_id("dev-th-0004")
DEV_GW_0001_OFFLINE = seeded_device_id("dev-gw-0001")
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
        "network": {"allow": ["10.0.0.0/8:1883"]},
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
                "filter": {"deviceTypes": ["camera"]},
                "target": {"type": "mqtt", "topic": f"iov/std/e2e-{RUN_ID}"},
            },
            token=ctx.tokens["admin"],
        ),
        201,
    )
    check(bool(body.get("subscriptionId")), f"缺少 subscriptionId: {body}")
    check((body.get("target") or {}).get("type") == "mqtt", f"target 不符: {body}")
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
    }
    state = State()
    state.put("issuer", args.jwt_issuer)
    state.put("audience", args.jwt_audience)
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
    parser.add_argument("--jwt-secret", default="iov-dev-jwt-secret-change-me")
    parser.add_argument("--jwt-issuer", default="iov-dev")
    parser.add_argument("--jwt-audience", default="iov-console")
    parser.add_argument(
        "--driver-signing-key", default="iov-dev-driver-signing-key-change-me"
    )
    parser.add_argument("--wait-ready", type=int, default=180)
    parser.add_argument("--timeout", type=float, default=20.0)
    parser.add_argument("--json-report", default="")
    parser.add_argument("--fail-fast", action="store_true")
    return parser.parse_args(argv)


if __name__ == "__main__":
    sys.exit(run(parse_args(sys.argv[1:])))
