#!/usr/bin/env python3
"""IOV-SDK 控制台真实浏览器端到端测试（Playwright + Chromium）。

设计目标
--------
- 串行执行，每条用例结束后执行清理并做「恢复校验」（与运行前基线比对）；
- 只创建带 ``browser-e2e-<runId>`` 前缀的测试数据，不删除库内既有业务数据；
- 每条用例捕获 console error、pageerror 与失败 ``/v1`` 请求，失败时落截图与日志；
- 不修改业务代码、不重启服务，仅通过控制台 UI（少量测试夹具走已有 HTTP API）。

运行方式
--------
::

    python3 -m venv tests/.venv
    tests/.venv/bin/pip install -r tests/e2e/browser/requirements.txt
    tests/.venv/bin/python -m playwright install chromium
    tests/.venv/bin/python tests/e2e/browser/run_console_e2e.py \
        --json-report /tmp/iov-console-e2e.json \
        --markdown-report /tmp/iov-console-e2e.md

前排条件：``docker compose up -d`` 已就绪（console 8088 / backend 8081），
``backend/deploy/console.jwt`` 存在；本机可执行 ``docker compose exec``
（用于备份与测试数据清理）。默认控制台地址 http://127.0.0.1:8088 。
"""

from __future__ import annotations

import argparse
import base64
import hashlib
import hmac
import json
import re
import secrets
import subprocess
import sys
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any, Callable, Iterable

from playwright.sync_api import (
    BrowserContext,
    Locator,
    Page,
    expect,
    sync_playwright,
)
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeoutError

REPO_ROOT = Path(__file__).resolve().parents[3]
DEFAULT_ARTIFACTS = REPO_ROOT / "tests" / "e2e" / "browser" / "artifacts"
RUN_ID = time.strftime("%Y%m%d%H%M%S") + "-" + secrets.token_hex(3)
PREFIX = f"browser-e2e-{RUN_ID}"

UUID_RE = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
SAFE_ID_RE = re.compile(r"^[0-9a-zA-Z._:\-]+$")


# ---------------------------------------------------------------------------
# 基础工具
# ---------------------------------------------------------------------------


class CaseError(AssertionError):
    """用例断言失败。"""


def check(condition: Any, message: str) -> None:
    if not condition:
        raise CaseError(message)


def now_iso() -> str:
    return datetime.now(UTC).isoformat().replace("+00:00", "Z")


def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if not path.exists():
        return values
    for line in path.read_text(encoding="utf-8").splitlines():
        text = line.strip()
        if not text or text.startswith("#") or "=" not in text:
            continue
        key, _, value = text.partition("=")
        values[key.strip()] = value.strip()
    return values


def safe(value: str) -> str:
    if not SAFE_ID_RE.match(value):
        raise CaseError(f"非法标识，拒绝拼接 SQL/URL: {value!r}")
    return value


def quoted(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


class Api:
    """后端 HTTP 客户端：用于测试夹具、基线快照与恢复校验。"""

    def __init__(self, base_url: str, token: str, tenant_id: str | None = None, timeout: float = 20.0) -> None:
        self.base_url = base_url.rstrip("/")
        self.token = token
        self.tenant_id = tenant_id
        self.timeout = timeout

    def request(
        self,
        method: str,
        path: str,
        body: Any = None,
        *,
        headers: dict[str, str] | None = None,
        expected: Iterable[int] = (200, 201, 204),
        auth: bool = True,
    ) -> Any:
        data = None
        request_headers = {"Accept": "application/json", **(headers or {})}
        if auth:
            request_headers["Authorization"] = f"Bearer {self.token}"
            if self.tenant_id:
                request_headers["X-Tenant-Id"] = self.tenant_id
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            request_headers["Content-Type"] = "application/json"
        request = urllib.request.Request(
            self.base_url + path, data=data, headers=request_headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=self.timeout) as response:
                raw = response.read()
                status = response.status
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            status = exc.code
        if status not in set(expected):
            raise CaseError(f"API {method} {path} 返回 {status}: {raw[:400]!r}")
        if not raw:
            return None
        try:
            return json.loads(raw.decode("utf-8"))
        except json.JSONDecodeError:
            return raw.decode("utf-8", "replace")

    def get(self, path: str, **kwargs: Any) -> Any:
        return self.request("GET", path, **kwargs)

    def post(self, path: str, body: Any = None, **kwargs: Any) -> Any:
        return self.request("POST", path, body, **kwargs)

    def list_all(self, path: str, limit: int = 100) -> list[dict[str, Any]]:
        items: list[dict[str, Any]] = []
        cursor: str | None = None
        for _ in range(100):
            sep = "&" if "?" in path else "?"
            url = f"{path}{sep}limit={limit}"
            if cursor:
                url += f"&cursor={urllib.parse.quote(cursor)}"
            page = self.get(url)
            if not isinstance(page, dict) or "items" not in page:
                break
            items.extend(page["items"])
            cursor = page.get("nextCursor")
            if not cursor:
                break
        return items


class Database:
    """通过 docker compose 执行备份与测试数据清理（只删除本次创建的行）。"""

    def __init__(self, compose_dir: Path, pg_service: str = "postgres", ch_service: str = "clickhouse") -> None:
        self.compose_dir = compose_dir
        self.pg_service = pg_service
        self.ch_service = ch_service
        self.available = True

    def _run(self, command: list[str], stdin: bytes | None = None) -> subprocess.CompletedProcess[bytes]:
        return subprocess.run(
            command,
            cwd=str(self.compose_dir),
            input=stdin,
            capture_output=True,
            timeout=120,
        )

    def psql(self, sql: str) -> str:
        result = self._run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                self.pg_service,
                "psql",
                "-U",
                "iov",
                "-d",
                "iov",
                "-v",
                "ON_ERROR_STOP=1",
                "-c",
                sql,
            ]
        )
        if result.returncode != 0:
            raise CaseError(
                f"psql 执行失败: {sql}\n{result.stderr.decode('utf-8', 'replace')[-800:]}"
            )
        return result.stdout.decode("utf-8", "replace")

    def clickhouse(self, sql: str) -> str:
        result = self._run(
            ["docker", "compose", "exec", "-T", self.ch_service, "clickhouse-client", "-q", sql]
        )
        if result.returncode != 0:
            raise CaseError(
                f"clickhouse 执行失败: {sql}\n{result.stderr.decode('utf-8', 'replace')[-800:]}"
            )
        return result.stdout.decode("utf-8", "replace")

    def pg_dump(self, target: Path) -> None:
        result = self._run(
            ["docker", "compose", "exec", "-T", self.pg_service, "pg_dump", "-U", "iov", "-d", "iov"]
        )
        if result.returncode != 0:
            raise CaseError(f"pg_dump 失败: {result.stderr.decode('utf-8', 'replace')[-800:]}")
        target.write_bytes(result.stdout)

    def ch_dump(self, target: Path) -> None:
        result = self._run(
            [
                "docker",
                "compose",
                "exec",
                "-T",
                self.ch_service,
                "clickhouse-client",
                "-q",
                "SELECT * FROM iov.alarm FORMAT TSVWithNames",
            ]
        )
        if result.returncode != 0:
            raise CaseError(f"clickhouse 备份失败: {result.stderr.decode('utf-8', 'replace')[-800:]}")
        target.write_bytes(result.stdout)


# ---------------------------------------------------------------------------
# 用例框架
# ---------------------------------------------------------------------------


@dataclass
class Case:
    case_id: str
    group: str
    title: str
    fn: Callable[["Ctx", "UI"], None]
    touched: tuple[str, ...] = ()
    allow_http: tuple[str, ...] = ()
    allow_console: tuple[str, ...] = ()


CASES: list[Case] = []


def case(
    case_id: str,
    group: str,
    title: str,
    *,
    touched: Iterable[str] = (),
    allow_http: Iterable[str] = (),
    allow_console: Iterable[str] = (),
) -> Callable[[Callable[["Ctx", "UI"], None]], Callable[["Ctx", "UI"], None]]:
    def decorator(fn: Callable[["Ctx", "UI"], None]) -> Callable[["Ctx", "UI"], None]:
        CASES.append(
            Case(
                case_id=case_id,
                group=group,
                title=title,
                fn=fn,
                touched=tuple(touched),
                allow_http=tuple(allow_http),
                allow_console=tuple(allow_console),
            )
        )
        return fn

    return decorator


@dataclass
class Capture:
    console_errors: list[str] = field(default_factory=list)
    page_errors: list[str] = field(default_factory=list)
    http_errors: list[str] = field(default_factory=list)


COLLECTIONS: dict[str, tuple[str, str, str]] = {
    # key: (API 路径, ID 字段, 业务标识字段)
    "vendors": ("/v1/vendors", "vendorId", "name"),
    "device_models": ("/v1/device-models", "modelId", "name"),
    "models": ("/v1/models", "definitionId", "modelId"),
    "mappings": ("/v1/mappings", "mappingId", "mappingKey"),
    "drivers": ("/v1/drivers", "driverId", "driverKey"),
    "devices": ("/v1/devices", "deviceId", "deviceKey"),
    "subscriptions": ("/v1/subscriptions", "subscriptionId", "subscriptionId"),
    "configs": ("/v1/configs", "versionId", "version"),
    "tenants": ("/v1/tenants", "tenantId", "name"),
    "exports": ("/v1/exports", "taskId", "taskId"),
    "gateways": ("/v1/gateways", "gatewayId", "name"),
    "edges": ("/v1/edges", "edgeId", "name"),
    "driver_instances": ("/v1/driver-instances", "instanceId", "driverId"),
}


class Ctx:
    def __init__(
        self,
        *,
        console_url: str,
        backend_url: str,
        token: str,
        api: Api,
        db: Database,
        artifacts: Path,
        driver_signing_key: str,
        headed: bool,
        slow_mo: int,
    ) -> None:
        self.console_url = console_url.rstrip("/")
        self.backend_url = backend_url.rstrip("/")
        self.token = token
        self.api = api
        self.db = db
        self.artifacts = artifacts
        self.driver_signing_key = driver_signing_key
        self.headed = headed
        self.slow_mo = slow_mo
        self.run_id = RUN_ID
        self.prefix = PREFIX
        self.baseline: dict[str, list[dict[str, Any]]] = {}
        self.baseline_ids: dict[str, set[str]] = {}
        self.capture = Capture()
        self.cleanups: list[tuple[str, Callable[[], None]]] = []
        self.case_notes: list[str] = []
        self._driver_id: str | None = None
        self._model_id: str | None = None
        self.logged_in = False

    # ---------------------------------------------------------- baseline
    def snapshot(self) -> None:
        for key, (path, id_field, _) in COLLECTIONS.items():
            items = self.api.list_all(path)
            self.baseline[key] = items
            ids: set[str] = set()
            for item in items:
                value = item.get(id_field)
                if isinstance(value, str):
                    ids.add(value)
            self.baseline_ids[key] = ids

    def current_ids(self, key: str) -> set[str]:
        path, id_field, _ = COLLECTIONS[key]
        return {item[id_field] for item in self.api.list_all(path) if item.get(id_field)}

    def verify_restored(self, keys: Iterable[str]) -> None:
        problems: list[str] = []
        for key in keys:
            if key not in COLLECTIONS:
                continue
            baseline = self.baseline_ids.get(key, set())
            current = self.current_ids(key)
            if current == baseline:
                continue
            added = sorted(current - baseline)
            removed = sorted(baseline - current)
            problems.append(
                f"{key} 未恢复到基线（新增 {len(added)} 条 {added[:3]}，缺失 {len(removed)} 条 {removed[:3]}）"
            )
        if problems:
            raise CaseError("恢复校验失败: " + "；".join(problems))

    def assert_no_prefix_leftovers(self) -> None:
        hits: list[str] = []
        for key, (path, id_field, label_field) in COLLECTIONS.items():
            for item in self.api.list_all(path):
                text = " ".join(
                    str(item.get(name, "")) for name in (id_field, label_field, "name", "deviceKey", "mappingKey", "subscriptionId")
                )
                if PREFIX in text:
                    hits.append(f"{key}:{text[:120]}")
        if hits:
            raise CaseError("检测到测试数据残留: " + "; ".join(hits[:5]))

    # ---------------------------------------------------------- cleanups
    def add_cleanup(self, name: str, fn: Callable[[], None]) -> None:
        self.cleanups.append((name, fn))

    def run_cleanups(self) -> list[str]:
        errors: list[str] = []
        while self.cleanups:
            name, fn = self.cleanups.pop()
            try:
                fn()
            except Exception as exc:  # noqa: BLE001 - 清理失败需完整记录
                errors.append(f"{name}: {type(exc).__name__}: {exc}")
        return errors

    # ---------------------------------------------------------- fixtures
    def seeded_driver_model(self) -> tuple[str, str]:
        if not self._driver_id:
            drivers = self.api.list_all("/v1/drivers")
            check(drivers, "缺少可用的种子驱动")
            self._driver_id = drivers[0]["driverId"]
        if not self._model_id:
            models = self.api.list_all("/v1/device-models")
            check(models, "缺少可用的种子设备型号")
            self._model_id = models[0]["modelId"]
        return self._driver_id, self._model_id

    def create_device_fixture(self, suffix: str = "dev") -> dict[str, Any]:
        driver_id, model_id = self.seeded_driver_model()
        device_key = f"{PREFIX}-{suffix}"
        device = self.api.post(
            "/v1/devices",
            {"deviceKey": device_key, "driverId": driver_id, "modelId": model_id, "firmwareVersion": "1.0.0"},
        )
        device_id = device["deviceId"]
        self.add_cleanup(f"删除测试设备 {device_key}", lambda: self.cleanup_device(device_id))
        return device

    def cleanup_device(self, device_id: str) -> None:
        self.db.psql(
            f"""
            DELETE FROM device_tag WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM command_attempt WHERE command_id IN
              (SELECT command_id FROM command WHERE device_id = {quoted(safe(device_id))});
            DELETE FROM command_reply WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM command_outbox WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM command WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM device_identity WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM device_lease WHERE device_id = {quoted(safe(device_id))};
            DELETE FROM device WHERE device_id = {quoted(safe(device_id))};
            """
        )

    def sql_delete(self, table: str, column: str, value: str) -> None:
        self.db.psql(f"DELETE FROM {table} WHERE {column} = {quoted(value)}")

    def find_id(self, key: str, label_field: str, label_value: str) -> str:
        path, id_field, _ = COLLECTIONS[key]
        for item in self.api.list_all(path):
            if str(item.get(label_field)) == label_value:
                return str(item[id_field])
        raise CaseError(f"{key} 中未找到 {label_field}={label_value}")


@dataclass
class CaseResult:
    case_id: str
    group: str
    title: str
    status: str
    elapsed_ms: int
    error: str | None = None
    cleanup_errors: list[str] = field(default_factory=list)
    screenshot: str | None = None
    console_log: str | None = None


# ---------------------------------------------------------------------------
# 浏览器封装
# ---------------------------------------------------------------------------


class UI:
    def __init__(self, ctx: Ctx, page: Page, capture: Capture) -> None:
        self.ctx = ctx
        self.page = page
        self.capture = capture
        title = page.locator(".page-title, .login-title")
        self.title = title

    # ---------------------------------------------------------- 导航 / 登录
    def goto(self, path: str, *, title: str | None = None, wait: int = 400) -> None:
        self.page.goto(self.ctx.console_url + path, wait_until="domcontentloaded")
        self.page.locator(".page, .login-page").first.wait_for(timeout=20000)
        self.page.wait_for_load_state("networkidle")
        self.page.wait_for_timeout(wait)
        if title:
            expect(self.page.locator(".page-title").first).to_contain_text(title)

    def ensure_session(self) -> None:
        self.page.goto(self.ctx.console_url + "/ops", wait_until="domcontentloaded")
        self.page.wait_for_timeout(600)
        if "/login" in self.page.url:
            self.login()
        self.ctx.logged_in = True

    def login(self) -> None:
        self.page.goto(self.ctx.console_url + "/login", wait_until="domcontentloaded")
        self.page.wait_for_timeout(400)
        if "/login" not in self.page.url:
            self.ctx.logged_in = True
            return
        self.page.locator("textarea").first.fill(self.ctx.token)
        self.page.get_by_role("button", name="进入控制台").click()
        self.page.wait_for_url(re.compile(r".*/ops"), timeout=20000)
        self.page.wait_for_timeout(500)
        self.ctx.logged_in = True

    # ---------------------------------------------------------- 元素
    def dialog(self, title: str, timeout: float = 15.0) -> Locator:
        deadline = time.time() + timeout
        while time.time() < deadline:
            dialogs = self.page.locator(".el-dialog:visible")
            for index in range(dialogs.count()):
                dialog = dialogs.nth(index)
                try:
                    text = dialog.locator(".el-dialog__title").first.inner_text(timeout=800)
                except PlaywrightError:
                    continue
                if text.strip() == title:
                    return dialog
            self.page.wait_for_timeout(120)
        raise CaseError(f"未找到可见对话框: {title}")

    def close_dialog(self) -> None:
        self.page.keyboard.press("Escape")
        self.page.wait_for_timeout(250)

    def form_item(self, scope: Locator, label: str) -> Locator:
        labels = scope.locator(".el-form-item__label").filter(
            has_text=re.compile(rf"^\s*{re.escape(label)}\s*$")
        )
        if labels.count() == 0:
            labels = scope.locator(".el-form-item__label").filter(has_text=label)
        check(labels.count() > 0, f"表单中未找到标签: {label}")
        return labels.first.locator("xpath=..")

    def fill(self, scope: Locator, label: str, value: str) -> None:
        item = self.form_item(scope, label)
        target = item.locator("textarea, input").first
        target.click()
        target.fill(value)

    def select(self, scope: Locator, label: str, option: str) -> None:
        item = self.form_item(scope, label)
        item.locator(".el-select").first.click()
        self._pick_option(option)

    def select_index(self, scope: Locator, index: int, option: str) -> None:
        scope.locator(".el-select").nth(index).click()
        self._pick_option(option)

    def _pick_option(self, option: str) -> None:
        dropdown = self.page.locator(".el-select-dropdown__item:visible").filter(has_text=option).first
        dropdown.wait_for(timeout=8000)
        dropdown.click()
        self.page.wait_for_timeout(150)

    def button(self, scope: Locator, name: str) -> Locator:
        button = scope.get_by_role("button", name=name, exact=True).first
        button.wait_for(timeout=8000)
        return button

    def click_button(self, scope: Locator, name: str) -> None:
        self.button(scope, name).click()

    def toast(self, text: str = "操作成功", timeout: float = 12000) -> str:
        message = self.page.locator(".el-message").filter(has_text=text).first
        message.wait_for(timeout=timeout)
        content = message.inner_text()
        return content

    def toast_message(self, timeout: float = 12000) -> str:
        message = self.page.locator(".el-message").first
        message.wait_for(timeout=timeout)
        return message.inner_text()

    def reason_prompt(self, reason: str = "browser-e2e 自动化测试") -> None:
        box = self.page.locator(".el-message-box:visible").first
        box.wait_for(timeout=8000)
        box.locator("input").first.fill(reason)
        box.locator("button.el-button--primary").click()
        self.page.wait_for_timeout(200)

    def confirm_box(self) -> None:
        box = self.page.locator(".el-message-box:visible").first
        box.wait_for(timeout=8000)
        box.locator("button.el-button--primary").click()
        self.page.wait_for_timeout(200)

    def row(self, text: str) -> Locator:
        row = self.page.locator(".el-table__row").filter(has_text=text).first
        row.wait_for(timeout=12000)
        return row

    def wait_table(self) -> None:
        self.page.locator(".el-table").first.wait_for(timeout=12000)
        self.page.wait_for_timeout(250)

    def tab(self, name: str) -> None:
        item = self.page.locator(".el-tabs__item").filter(has_text=re.compile(rf"^\s*{re.escape(name)}\s*$")).first
        item.click()
        self.page.wait_for_timeout(400)

    def switch(self) -> None:
        self.page.locator(".el-switch").first.click()
        self.page.wait_for_timeout(150)


# ---------------------------------------------------------------------------
# 登录与会话
# ---------------------------------------------------------------------------


@case("LOGIN-01", "登录", "未登录访问受保护页面跳转登录并携带 redirect")
def test_login_01(ctx: Ctx, ui: UI) -> None:
    ui.page.goto(ctx.console_url + "/devices", wait_until="domcontentloaded")
    ui.page.wait_for_timeout(600)
    check("/login" in ui.page.url, f"未跳转登录页: {ui.page.url}")
    check("redirect=" in ui.page.url, f"登录页缺少 redirect 参数: {ui.page.url}")
    expect(ui.page.locator(".login-title")).to_contain_text("登录控制台")


@case(
    "LOGIN-02",
    "登录",
    "无效 JWT 登录被拒绝且不建立会话",
    allow_http=("401",),
    allow_console=("Failed to load resource",),
)
def test_login_02(ctx: Ctx, ui: UI) -> None:
    ui.page.goto(ctx.console_url + "/login", wait_until="domcontentloaded")
    ui.page.wait_for_timeout(400)
    header = {"alg": "HS256", "typ": "JWT"}
    payload = {
        "sub": "browser-e2e-invalid",
        "tenantId": "00000000-0000-0000-0000-000000000000",
        "roles": ["readonly"],
        "exp": int(time.time()) + 3600,
        "iss": "iov-dev",
        "aud": "iov-console",
    }

    def b64(data: dict[str, Any]) -> str:
        raw = json.dumps(data, separators=(",", ":")).encode("utf-8")
        return base64.urlsafe_b64encode(raw).decode("utf-8").rstrip("=")

    bad_token = f"{b64(header)}.{b64(payload)}.{base64.urlsafe_b64encode(bytes(32)).decode('utf-8').rstrip('=')}"
    ui.page.locator("textarea").first.fill(bad_token)
    ui.page.get_by_role("button", name="进入控制台").click()
    ui.page.locator(".el-alert").first.wait_for(timeout=12000)
    check(bool(ui.page.locator(".el-alert").first.inner_text().strip()), "无效令牌未显示错误提示")
    check("/login" in ui.page.url, "无效令牌不应离开登录页")
    session = ui.page.evaluate("() => localStorage.getItem('iov.console.session')")
    check(session in (None, ""), f"无效令牌不应写入会话: {session}")


@case("LOGIN-03", "登录", "有效 JWT 登录成功、会话持久化并展示运维大盘")
def test_login_03(ctx: Ctx, ui: UI) -> None:
    ui.login()
    expect(ui.page.locator(".page-title")).to_contain_text("运维大盘")
    expect(ui.page.locator(".layout-header")).to_contain_text("demo-admin")
    ui.page.reload(wait_until="networkidle")
    ui.page.wait_for_timeout(500)
    check("/ops" in ui.page.url, f"刷新后会话丢失: {ui.page.url}")
    expect(ui.page.locator(".page-title")).to_contain_text("运维大盘")


@case("LOGIN-04", "登录", "退出登录清理会话并重新拦截受保护路由")
def test_login_04(ctx: Ctx, ui: UI) -> None:
    ui.goto("/ops", title="运维大盘")
    ui.page.locator(".layout-header .el-dropdown").first.click()
    ui.page.wait_for_timeout(250)
    ui.page.locator(".el-dropdown-menu__item").filter(has_text="退出登录").first.click()
    ui.page.wait_for_timeout(600)
    check("/login" in ui.page.url, f"退出后未回到登录页: {ui.page.url}")
    session = ui.page.evaluate("() => localStorage.getItem('iov.console.session')")
    check(session in (None, ""), "退出后会话未清理")
    ui.page.goto(ctx.console_url + "/devices", wait_until="domcontentloaded")
    ui.page.wait_for_timeout(600)
    check("/login" in ui.page.url, "退出后仍可访问受保护页面")
    ui.login()
    expect(ui.page.locator(".page-title")).to_contain_text("运维大盘")


# ---------------------------------------------------------------------------
# 运维大盘
# ---------------------------------------------------------------------------


@case("OPS-01", "运维大盘", "就绪状态、关键指标渲染与设备下钻")
def test_ops_01(ctx: Ctx, ui: UI) -> None:
    ui.goto("/ops", title="运维大盘")
    cards = ui.page.locator(".stat-card")
    check(cards.count() == 6, f"大盘统计卡片数量异常: {cards.count()}")
    body = ui.page.locator(".page").inner_text()
    check("ready" in body or "正常" in body, "就绪状态未显示 ready/正常")
    check("cell-a" in body, "Cell 信息未渲染")
    ui.wait_table()
    rows = ui.page.locator(".el-table__row")
    check(rows.count() >= 1, "关键指标表为空")
    with ui.page.expect_response(lambda response: "/metrics" in response.url and response.status == 200):
        ui.click_button(ui.page.locator(".page-header"), "刷新")
    ui.page.wait_for_timeout(500)
    check("最近刷新" in ui.page.locator(".page").inner_text(), "最近刷新时间未更新")
    ui.click_button(ui.page.locator(".page-header"), "下钻到设备")
    ui.page.wait_for_url(re.compile(r".*/devices$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text="设备列表").wait_for()


# ---------------------------------------------------------------------------
# 设备目录
# ---------------------------------------------------------------------------


@case("CAT-01", "设备目录", "厂商列表、创建与详情回显", touched=("vendors",))
def test_cat_01(ctx: Ctx, ui: UI) -> None:
    ui.goto("/vendors", title="厂商")
    ui.wait_table()
    name = f"{PREFIX}-vendor"
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建厂商")
    ui.fill(dialog, "名称", name)
    ui.fill(dialog, "联系人", "browser-e2e")
    ui.fill(dialog, "SDK 版本", "9.9.9")
    ui.fill(dialog, "授权条款", "自动化测试数据")
    ui.fill(dialog, "协议（逗号分隔）", "MQTT,HTTP")
    ui.fill(dialog, "兼容性（JSON）", '{"platform":">=4.2.0"}')
    ui.click_button(dialog, "保存")
    ui.toast()
    vendor_id = ctx.find_id("vendors", "name", name)
    ctx.add_cleanup(f"删除测试厂商 {name}", lambda: ctx.sql_delete("vendor", "vendor_id", vendor_id))
    row = ui.row(name)
    check(vendor_id in row.inner_text(), "厂商行未展示 vendorId")
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    text = detail.inner_text()
    check(name in text and vendor_id in text and "MQTT" in text, "厂商详情未回显完整字段")
    ui.close_dialog()
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=name).count() == 0,
        "删除后厂商仍出现在列表",
    )


@case("CAT-02", "设备目录", "设备型号创建、厂商关联与详情回显", touched=("device_models",))
def test_cat_02(ctx: Ctx, ui: UI) -> None:
    vendor_name = f"{PREFIX}-vendor-for-model"
    vendor = ctx.api.post("/v1/vendors", {"name": vendor_name, "protocols": ["MQTT"], "compatibility": {}})
    ctx.add_cleanup(
        f"删除测试厂商 {vendor_name}",
        lambda: ctx.sql_delete("vendor", "vendor_id", vendor["vendorId"]),
    )
    ui.goto("/device-models", title="设备型号")
    ui.wait_table()
    name = f"{PREFIX}-device-model"
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建设备型号")
    ui.select(dialog, "厂商", vendor_name)
    ui.fill(dialog, "名称", name)
    ui.fill(dialog, "设备类型", "sensor")
    ui.fill(dialog, "协议", "MQTT")
    ui.fill(dialog, "版本", "9.9.9")
    ui.fill(dialog, "能力（逗号分隔）", "telemetry,command")
    ui.fill(dialog, "固件范围", ">=1.0.0")
    ui.click_button(dialog, "保存")
    ui.toast()
    model_id = ctx.find_id("device_models", "name", name)
    ctx.add_cleanup(f"删除测试设备型号 {name}", lambda: ctx.sql_delete("device_model", "model_id", model_id))
    row = ui.row(name)
    check(vendor["vendorId"] in row.inner_text(), "设备型号行未展示厂商关联")
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    text = detail.inner_text()
    check(name in text and model_id in text and vendor["vendorId"] in text, "设备型号详情未回显完整字段")
    ui.close_dialog()
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=name).count() == 0,
        "删除后设备型号仍出现在列表",
    )


@case("CAT-03", "设备目录", "设备创建、详情、编辑与软删除", touched=("devices",))
def test_cat_03(ctx: Ctx, ui: UI) -> None:
    driver_id, model_id = ctx.seeded_driver_model()
    device_key = f"{PREFIX}-device"
    ui.goto("/devices", title="设备列表")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("创建设备")
    ui.fill(dialog, "设备键", device_key)
    ui.fill(dialog, "驱动", driver_id)
    ui.fill(dialog, "型号", model_id)
    ui.fill(dialog, "固件版本", "9.9.9")
    ui.fill(dialog, "安装位置", "browser-e2e-lab")
    ui.fill(dialog, "IP", "10.10.10.10")
    ui.fill(dialog, "联系人", "browser-e2e")
    ui.click_button(dialog, "保存")
    ui.toast()
    device_id = ctx.find_id("devices", "deviceKey", device_key)
    ctx.add_cleanup(f"删除测试设备 {device_key}", lambda: ctx.cleanup_device(device_id))
    row = ui.row(device_key)
    check(device_id in row.inner_text(), "设备列表未回显 deviceId")
    row.get_by_role("button", name="详情", exact=True).click()
    ui.page.wait_for_url(re.compile(rf".*/devices/{device_id}$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text=device_key).wait_for()
    page_text = ui.page.locator(".page").inner_text()
    check(device_id in page_text and model_id in page_text and "browser-e2e-lab" in page_text, "设备概览未回显完整字段")
    ui.click_button(ui.page.locator(".page-header"), "编辑设备")
    edit = ui.dialog("编辑设备")
    ui.fill(edit, "固件版本", "9.9.10")
    ui.fill(edit, "联系人", "browser-e2e-edited")
    ui.click_button(edit, "保存")
    ui.toast("设备已更新")
    ui.page.wait_for_timeout(600)
    check("9.9.10" in ui.page.locator(".page").inner_text(), "编辑后固件版本未回显")
    ui.goto("/devices", title="设备列表")
    ui.wait_table()
    row = ui.row(device_key)
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(ui.page.locator(".el-table__row").filter(has_text=device_key).count() == 0, "软删除后设备仍出现在列表")


@case("CAT-04", "设备目录", "设备详情页签、属性读取、标签新增与连通性", touched=("devices",))
def test_cat_04(ctx: Ctx, ui: UI) -> None:
    device = ctx.create_device_fixture("detail")
    device_id = device["deviceId"]
    ui.goto(f"/devices/{device_id}")
    ui.page.locator(".page-title").filter(has_text=device["deviceKey"]).wait_for()
    ui.click_button(ui.page.locator(".toolbar"), "连通性测试")
    connectivity = ui.dialog("寻址结果")
    text = connectivity.inner_text()
    check("cell" in text.lower() or "cell-a" in text, "连通性测试结果缺少 Cell 信息")
    ui.close_dialog()

    ui.tab("属性")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="读取属性"), "读取属性")
    ui.page.wait_for_timeout(800)
    check("epoch" in ui.page.locator(".page").inner_text(), "属性页未展示 epoch")

    ui.tab("事件")
    ui.click_button(ui.page.locator(".el-tab-pane:visible").last, "查询")
    ui.page.wait_for_timeout(600)

    ui.tab("指令")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="下发指令").first, "刷新")
    ui.page.wait_for_timeout(400)

    ui.tab("标签")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="新增标签"), "新增标签")
    tag_dialog = ui.dialog("新增标签")
    ui.fill(tag_dialog, "标签键", "browser-e2e-tag")
    ui.fill(tag_dialog, "标签值", "active")
    ui.click_button(tag_dialog, "保存")
    ui.toast()
    ui.row("browser-e2e-tag")

    tag_row = ui.row("browser-e2e-tag")
    tag_row.get_by_role("button", name="编辑", exact=True).click()
    tag_edit = ui.dialog("编辑标签")
    ui.fill(tag_edit, "标签值", "updated")
    ui.click_button(tag_edit, "保存")
    ui.toast()
    ui.page.wait_for_timeout(400)
    check("updated" in ui.row("browser-e2e-tag").inner_text(), "标签编辑后未回显新值")
    ui.row("browser-e2e-tag").get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text="browser-e2e-tag").count() == 0,
        "删除后标签仍出现在列表",
    )

    ui.tab("版本")
    ui.page.wait_for_timeout(500)
    version_text = ui.page.locator(".el-tab-pane:visible").last.inner_text()
    check("驱动" in version_text or "暂无数据" in version_text, "版本页未渲染")


@case("CAT-05", "设备目录", "批量导入设备并回显", touched=("devices",))
def test_cat_05(ctx: Ctx, ui: UI) -> None:
    driver_id, model_id = ctx.seeded_driver_model()
    device_key = f"{PREFIX}-imported"
    started = now_iso()
    ui.goto("/devices", title="设备列表")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "导入")
    dialog = ui.dialog("批量导入设备")
    rows = json.dumps(
        [
            {
                "device_key": device_key,
                "driver_id": driver_id,
                "model_id": model_id,
                "firmware_version": "1.0.0",
                "install_location": "browser-e2e-import",
            }
        ],
        ensure_ascii=False,
    )
    textarea = dialog.locator("textarea").first
    textarea.fill(rows)
    ui.click_button(dialog, "导入")
    ui.toast("导入结果")
    ui.page.wait_for_timeout(700)
    device_id = ctx.find_id("devices", "deviceKey", device_key)
    ctx.add_cleanup(f"删除导入设备 {device_key}", lambda: ctx.cleanup_device(device_id))
    ctx.add_cleanup(
        "删除导入任务记录",
        lambda: ctx.db.psql(f"DELETE FROM import_task WHERE created_at >= {quoted(started)}"),
    )
    ui.row(device_key)


# ---------------------------------------------------------------------------
# 治理：物模型 / 映射 / 驱动 / 配置
# ---------------------------------------------------------------------------


@case("GOV-01", "治理", "物模型创建、版本历史、发布与详情", touched=("models",))
def test_gov_01(ctx: Ctx, ui: UI) -> None:
    model_key = f"{PREFIX}.model"
    ui.goto("/models", title="物模型")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建物模型")
    ui.fill(dialog, "模型 ID", model_key)
    ui.fill(dialog, "产品 Key", f"{PREFIX}-product")
    ui.fill(dialog, "模型版本", "1.0.0")
    ui.fill(dialog, "Schema 版本", "1.0.0")
    ui.fill(
        dialog,
        "属性（JSON）",
        json.dumps(
            [{"key": "temperature", "name": "温度", "type": "float", "unit": "C"}],
            ensure_ascii=False,
        ),
    )
    ui.fill(dialog, "事件（JSON）", "[]")
    ui.fill(dialog, "服务（JSON）", "[]")
    ui.click_button(dialog, "保存")
    ui.toast()
    ctx.add_cleanup(
        f"删除测试物模型 {model_key}",
        lambda: ctx.db.psql(f"DELETE FROM model_definition WHERE model_id = {quoted(model_key)}"),
    )
    row = ui.row(model_key)
    check("DRAFT" in row.inner_text(), "新物模型未显示 DRAFT")
    row.get_by_role("button", name="版本历史", exact=True).click()
    versions = ui.dialog("版本历史")
    versions.locator(".el-table__row").first.wait_for(timeout=12000)
    check(versions.locator(".el-table__row").count() >= 1, "版本历史为空")
    ui.close_dialog()
    row.get_by_role("button", name="发布", exact=True).click()
    ui.reason_prompt("browser-e2e 发布物模型")
    ui.toast()
    ui.page.wait_for_timeout(800)
    row = ui.row(model_key)
    check("PUBLISHED" in row.inner_text(), "发布后物模型状态未更新")
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    check(model_key in detail.inner_text(), "物模型详情未回显 modelId")
    ui.close_dialog()


@case(
    "GOV-02",
    "治理",
    "映射创建、校验、编辑新版本（ACTIVE 行不展示删除）",
    touched=("mappings",),
)
def test_gov_02(ctx: Ctx, ui: UI) -> None:
    models = ctx.api.list_all("/v1/models")
    check(models, "缺少可用于映射测试的物模型")
    model_id = models[0]["modelId"]
    device_id = ctx.api.list_all("/v1/devices")[0]["deviceId"]
    mapping_key = f"{PREFIX}-mapping"
    ui.goto("/mappings", title="映射")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建映射")
    ui.fill(dialog, "映射键", mapping_key)
    ui.fill(dialog, "映射版本", "1.0.0")
    ui.fill(dialog, "模型 ID", model_id)
    ui.fill(dialog, "设备 ID", device_id)
    rule_row = dialog.locator(".el-table__row").first
    rule_inputs = rule_row.locator("input")
    rule_inputs.nth(0).fill("$.temperature")
    rule_inputs.nth(1).fill("telemetry.temperature")
    ui.click_button(dialog, "校验")
    ui.toast("校验通过")
    ui.click_button(dialog, "保存")
    ui.toast()
    ctx.add_cleanup(
        f"删除测试映射 {mapping_key}",
        lambda: ctx.db.psql(f"DELETE FROM mapping WHERE mapping_key = {quoted(mapping_key)}"),
    )
    rows = ui.page.locator(".el-table__row").filter(has_text=mapping_key)
    expect(rows).to_have_count(1, timeout=8000)
    check(rows.count() == 1, f"映射创建未回显: {rows.count()}")
    row = rows.first
    row.get_by_role("button", name="编辑", exact=True).click()
    dialog = ui.dialog("编辑映射（生成新版本）")
    check(dialog.locator("input").nth(1).input_value().startswith("1.0."), "编辑未自动生成新版本号")
    ui.click_button(dialog, "保存")
    ui.toast()
    ui.page.wait_for_timeout(700)
    rows = ui.page.locator(".el-table__row").filter(has_text=mapping_key)
    check(rows.count() == 2, f"映射新版本未回显: {rows.count()}")
    newest = rows.filter(has_text="1.0.1").first
    expect(newest).to_be_visible()
    newest.get_by_role("button", name="校验", exact=True).click()
    ui.toast("校验通过")
    # ACTIVE 映射按状态隐藏删除入口（后端仅允许删除 DRAFT，避免点击后 409）
    check(
        rows.first.get_by_role("button", name="删除", exact=True).count() == 0,
        "ACTIVE 映射不应展示删除入口",
    )
    ctx.case_notes.append("映射删除入口按状态显隐：ACTIVE 行不再展示删除按钮")


@case("GOV-03", "治理", "映射调试台预览与平台校验", touched=("mappings",))
def test_gov_03(ctx: Ctx, ui: UI) -> None:
    models = ctx.api.list_all("/v1/models")
    check(models, "缺少可用于映射调试的物模型")
    model_id = models[0]["modelId"]
    mapping_key = f"{PREFIX}-mapping-debug"
    created = ctx.api.post(
        "/v1/mappings",
        {
            "mappingKey": mapping_key,
            "mappingVersion": "1.0.0",
            "modelId": model_id,
            "scope": {"type": "tenant"},
            "rules": [{"source": "$.temperature", "target": "telemetry.temperature"}],
        },
    )
    ctx.add_cleanup(
        f"删除调试映射 {mapping_key}",
        lambda: ctx.db.psql(f"DELETE FROM mapping WHERE mapping_id = {quoted(created['mappingId'])}"),
    )
    ui.goto("/mappings", title="映射")
    ui.wait_table()
    row = ui.row(mapping_key)
    row.get_by_role("button", name="调试台", exact=True).click()
    ui.page.wait_for_url(re.compile(r".*/mappings/[0-9a-f-]+/debug.*"), timeout=12000)
    expect(ui.page.locator(".page-title")).to_contain_text("映射调试台")
    textarea = ui.page.locator(".el-textarea textarea").first
    textarea.fill('{"temperature": 42}')
    ui.click_button(ui.page.locator(".el-card").filter(has_text="原始报文").first, "解析")
    ui.page.wait_for_timeout(400)
    extracted = ui.page.locator(".el-card").filter(has_text="规则级提取预览").first
    check("42" in extracted.inner_text(), "映射调试预览未提取到字段值")
    ui.click_button(ui.page.locator(".page-header"), "调用平台校验")
    ui.page.wait_for_timeout(1000)
    validation = ui.page.locator(".el-card").filter(has_text="校验结果").first
    check("校验通过" in validation.inner_text(), "映射调试平台校验未通过")


@case("GOV-04", "治理", "物模型草稿删除入口与状态约束", touched=("models",))
def test_gov_04(ctx: Ctx, ui: UI) -> None:
    model_key = f"{PREFIX}-model-delete"
    ctx.api.post(
        "/v1/models",
        {
            "modelId": model_key,
            "productKey": f"brow{RUN_ID.replace('-', '')[:10]}",
            "modelVersion": "1.0.0",
            "schemaVersion": "1.0.0",
            "properties": [],
            "events": [],
            "services": [],
        },
    )
    ctx.add_cleanup(
        f"删除测试物模型 {model_key}",
        lambda: ctx.api.request("DELETE", f"/v1/models/{model_key}", expected=(204, 404)),
    )
    ui.goto("/models", title="物模型")
    ui.wait_table()
    row = ui.row(model_key)
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=model_key).count() == 0,
        "删除后物模型仍出现在列表",
    )


@case("DRV-01", "治理", "驱动列表与详情渲染")
def test_drv_01(ctx: Ctx, ui: UI) -> None:
    drivers = ctx.api.list_all("/v1/drivers")
    check(drivers, "驱动列表为空")
    driver = drivers[0]
    ui.goto("/drivers", title="驱动")
    ui.wait_table()
    row = ui.row(driver["driverId"])
    check(driver["driverKey"] in row.inner_text(), "驱动行未展示 driverKey")
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    text = detail.inner_text()
    check(driver["driverId"] in text and "runtime" in text, "驱动详情未回显完整 manifest")
    ui.close_dialog()


@case("DRV-02", "治理", "驱动注册、灰度升级与回滚", touched=("drivers",))
def test_drv_02(ctx: Ctx, ui: UI) -> None:
    driver_key = f"{PREFIX}-driver"
    v1 = sign_manifest(ctx.driver_signing_key, driver_key, "1.0.0")
    v2 = sign_manifest(ctx.driver_signing_key, driver_key, "1.0.1")
    ui.goto("/drivers", title="驱动")
    ui.wait_table()
    for manifest in (v1, v2):
        ui.click_button(ui.page.locator(".page-header"), "新建")
        dialog = ui.dialog("注册驱动（Manifest）")
        dialog.locator("textarea").first.fill(manifest)
        ui.click_button(dialog, "提交")
        ui.toast()
        ui.page.wait_for_timeout(500)
    driver_id = ctx.find_id("drivers", "driverKey", driver_key)
    ctx.add_cleanup(f"删除测试驱动 {driver_key}", lambda: ctx.sql_delete("driver", "driver_id", driver_id))
    row = ui.row(driver_key)
    check("1.0.0" in row.inner_text(), "驱动注册后未回显当前版本")
    row.get_by_role("button", name="升级", exact=True).click()
    upgrade = ui.dialog("驱动灰度升级")
    ui.fill(upgrade, "版本", "1.0.1")
    ui.click_button(upgrade, "升级")
    ui.toast()
    ui.page.wait_for_timeout(700)
    check("1.0.1" in ui.row(driver_key).inner_text(), "灰度升级后当前版本未更新")
    ui.row(driver_key).get_by_role("button", name="回滚", exact=True).click()
    ui.reason_prompt("browser-e2e 驱动回滚")
    ui.toast()
    ui.page.wait_for_timeout(700)
    check("1.0.0" in ui.row(driver_key).inner_text(), "回滚后当前版本未恢复")


@case("DRVINST-01", "治理", "驱动实例列表、详情、调用、热配置与停止", touched=("drivers", "driver_instances"))
def test_drvinst_01(ctx: Ctx, ui: UI) -> None:
    driver_key = f"{PREFIX}-rt-driver"
    manifest = sign_manifest(ctx.driver_signing_key, driver_key, "1.0.0", entrypoint="echo_driver.py")
    registered = ctx.api.post("/v1/drivers", json.loads(manifest))
    driver_id = registered["driverId"]
    instance = ctx.api.post(
        f"/v1/drivers/{driver_id}/instances",
        {"version": "1.0.0", "config": {"version": "1"}},
    )
    instance_id = instance["instanceId"]
    ctx.add_cleanup(
        f"清理测试驱动实例 {instance_id}",
        lambda: cleanup_runtime_driver(ctx, driver_id, instance_id),
    )
    check(instance.get("state") == "RUNNING", f"测试驱动实例未进入 RUNNING: {instance}")

    ui.goto("/driver-instances", title="驱动实例")
    ui.wait_table()
    row = ui.row(instance_id)
    check("RUNNING" in row.inner_text(), "驱动实例列表未展示 RUNNING 状态")
    row.get_by_role("button", name="详情", exact=True).click()
    ui.page.wait_for_url(re.compile(rf".*/driver-instances/{instance_id}$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text="驱动实例").wait_for()
    ui.page.locator(".page").filter(has_text=driver_id).wait_for()
    page_text = ui.page.locator(".page").inner_text()
    check(instance_id in page_text and driver_id in page_text, "驱动实例详情未回显 ID")

    ui.tab("健康与熔断")
    ui.page.locator(".page").filter(has_text="CLOSED").wait_for()
    check("CLOSED" in ui.page.locator(".page").inner_text(), "健康页未展示熔断状态 CLOSED")
    ui.tab("健康历史")
    check(ui.page.locator(".el-table__row").count() >= 1, "健康历史为空")

    ui.click_button(ui.page.locator(".page-header"), "调用")
    invoke = ui.dialog("调用驱动方法")
    check(invoke.locator(".el-select").first.inner_text().strip() != "", "调用方法未默认选中")
    ui.click_button(invoke, "提交")
    result = ui.dialog("调用结果")
    check("mock" in result.inner_text(), "IPC info 调用结果未展示 mock 协议")
    ui.close_dialog()

    ui.click_button(ui.page.locator(".page-header"), "热配置")
    config = ui.dialog("推送热配置")
    ui.fill(config, "配置（JSON）", '{"version": "2"}')
    ui.click_button(config, "提交")
    config_result = ui.dialog("热配置结果")
    check("collectionIntervalS" in config_result.inner_text(), "热配置结果未回显采集周期")
    ui.close_dialog()

    ui.click_button(ui.page.locator(".page-header"), "停止")
    ui.confirm_box()
    ui.toast()
    ui.page.wait_for_timeout(1000)
    check("STOPPED" in ui.page.locator(".page").inner_text(), "停止后实例状态未变为 STOPPED")


@case("GW-01", "接入", "网关创建、启停、详情与点位查看", touched=("gateways",))
def test_gw_01(ctx: Ctx, ui: UI) -> None:
    name = f"{PREFIX}-gateway"
    ui.goto("/gateways", title="网关")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建网关")
    ui.fill(dialog, "名称", name)
    ui.select(dialog, "协议类型", "MQTT")
    ui.fill(dialog, "描述", "browser-e2e gateway")
    ui.fill(dialog, "连接配置（JSON）", '{"simulate": true}')
    ui.click_button(dialog, "保存")
    ui.toast()
    gateway_id = ctx.find_id("gateways", "name", name)
    ctx.add_cleanup(f"清理测试网关 {name}", lambda: cleanup_gateway(ctx, gateway_id))
    row = ui.row(name)
    check("MQTT" in row.inner_text(), "网关列表未展示协议类型")
    check("STOPPED" in row.inner_text(), "新建网关应为 STOPPED")

    row.get_by_role("button", name="启动", exact=True).click()
    ui.toast()
    ui.page.wait_for_timeout(800)
    check("RUNNING" in ui.row(name).inner_text(), "启动后网关状态未变为 RUNNING")

    ctx.api.post(
        f"/v1/gateways/{gateway_id}/points",
        {
            "source": "holding:1",
            "target": "temperature",
            "dataType": "float",
            "scale": 1,
            "offset": 0,
            "unit": "C",
            "writable": False,
        },
    )
    ui.row(name).get_by_role("button", name="详情", exact=True).click()
    ui.page.wait_for_url(re.compile(rf".*/gateways/{gateway_id}$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text=name).wait_for()
    ui.page.locator(".page").filter(has_text=gateway_id).wait_for()
    page_text = ui.page.locator(".page").inner_text()
    check(gateway_id in page_text and "MQTT" in page_text, "网关详情未回显概览字段")
    ui.tab("点位映射")
    check("temperature" in ui.page.locator(".page").inner_text(), "点位映射未展示测试点位")

    ui.click_button(ui.page.locator(".page-header"), "停止")
    ui.confirm_box()
    ui.toast()
    ui.page.wait_for_timeout(800)
    check("STOPPED" in ui.page.locator(".page").inner_text(), "停止后网关状态未变为 STOPPED")


@case("EDGE-01", "接入", "边缘列表、详情、阈值规则与补传状态", touched=("edges",))
def test_edge_01(ctx: Ctx, ui: UI) -> None:
    edge_id = f"{PREFIX}-edge"
    name = f"{PREFIX}-edge-agent"
    ctx.api.request(
        "PUT",
        f"/v1/edges/{edge_id}",
        {
            "name": name,
            "cellId": "cell-a",
            "status": "ACTIVE",
            "thresholdRules": [
                {
                    "field": "temperature",
                    "op": "gt",
                    "threshold": 80,
                    "code": "edge.overheat",
                    "level": "critical",
                    "message": "browser-e2e overheat",
                }
            ],
            "spoolMaxDays": 3,
            "spoolMaxDiskRatio": 0.1,
        },
    )
    ctx.add_cleanup(f"清理测试边缘 {edge_id}", lambda: cleanup_edge(ctx, edge_id))

    ui.goto("/edges", title="边缘")
    ui.wait_table()
    row = ui.row(edge_id)
    check(name in row.inner_text() and "ACTIVE" in row.inner_text(), "边缘列表未回显名称/状态")
    check("1" in row.inner_text(), "边缘列表未回显阈值规则数")
    row.get_by_role("button", name="详情", exact=True).click()
    ui.page.wait_for_url(re.compile(rf".*/edges/{edge_id}$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text=name).wait_for()
    ui.page.locator(".page").filter(has_text=edge_id).wait_for()
    page_text = ui.page.locator(".page").inner_text()
    check(edge_id in page_text and "本地归一" in page_text, "边缘概览未回显 ID/本地归一")
    check("断网补传配置" in page_text, "边缘概览未回显断网补传配置")

    ui.tab("阈值告警规则")
    rules_text = ui.page.locator(".page").inner_text()
    check("temperature" in rules_text and "edge.overheat" in rules_text, "阈值规则未回显")
    ui.tab("补传状态")
    ui.click_button(ui.page.locator(".toolbar"), "刷新状态")
    ui.page.wait_for_timeout(500)
    spool_text = ui.page.locator(".page").inner_text()
    check("待补传条数" in spool_text and "Spool 使用率" in spool_text, "补传状态未渲染")


@case("CFG-01", "配置发布", "配置发布、详情与回滚", touched=("configs",))
def test_cfg_01(ctx: Ctx, ui: UI) -> None:
    version = f"1.0.{int(time.time()) % 1000000}{secrets.randbelow(1000):03d}"
    ui.goto("/configs", title="配置发布")
    ui.wait_table()
    for payload in ('{"browserE2E": true, "revision": 1}', '{"browserE2E": true, "revision": 2}'):
        ui.click_button(ui.page.locator(".page-header"), "发布")
        dialog = ui.dialog("发布配置")
        ui.fill(dialog, "版本", version)
        ui.fill(dialog, "灰度比例（%）", "100")
        ui.fill(dialog, "配置内容（JSON）", payload)
        ui.click_button(dialog, "发布")
        ui.toast()
        ui.page.wait_for_timeout(500)
    ctx.add_cleanup(
        f"删除测试配置 {version}",
        lambda: ctx.db.psql(f"DELETE FROM config_version WHERE version = {quoted(version)}"),
    )
    rows = ui.page.locator(".el-table__row").filter(has_text=version)
    check(rows.count() >= 2, f"同版本多修订未回显: {rows.count()}")
    row = rows.first
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    check(version in detail.inner_text() and "browserE2E" in detail.inner_text(), "配置详情未回显 payload")
    ui.close_dialog()
    ui.page.locator(".el-table__row").filter(has_text=version).first.get_by_role(
        "button", name="回滚", exact=True
    ).click()
    ui.reason_prompt("browser-e2e 配置回滚")
    ui.toast()
    ui.page.wait_for_timeout(800)
    check(
        ui.page.locator(".el-table__row").filter(has_text=version).count() >= 3,
        "配置回滚未生成新修订",
    )


# ---------------------------------------------------------------------------
# 运行：订阅 / 命令 / 告警
# ---------------------------------------------------------------------------


@case("RUN-01", "运行", "订阅创建（MQTT/Webhook）与删除", touched=("subscriptions",))
def test_run_01(ctx: Ctx, ui: UI) -> None:
    topic = f"browser/e2e/{RUN_ID}"
    ui.goto("/subscriptions", title="订阅")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建订阅")
    ui.select(dialog, "目标类型", "mqtt")
    ui.fill(dialog, "MQTT Topic", topic)
    ui.fill(dialog, "事件类型（逗号分隔）", "alarm")
    ui.click_button(dialog, "保存")
    ui.toast()
    ui.row(topic)
    ctx.add_cleanup(
        "删除测试 MQTT 订阅",
        lambda: ctx.db.psql(f"DELETE FROM subscription WHERE target->>'topic' = {quoted(topic)}"),
    )
    ui.row(topic).get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt("browser-e2e 删除 MQTT 订阅")
    ui.toast()
    ui.page.wait_for_timeout(500)

    url = f"https://example.invalid/{RUN_ID}"
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建订阅")
    ui.select(dialog, "目标类型", "webhook")
    ui.fill(dialog, "Webhook URL", url)
    ui.click_button(dialog, "保存")
    ui.toast()
    ui.row(url)
    ctx.add_cleanup(
        "删除测试 Webhook 订阅",
        lambda: ctx.db.psql(f"DELETE FROM subscription WHERE target->>'url' = {quoted(url)}"),
    )
    ui.row(url).get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt("browser-e2e 删除 Webhook 订阅")
    ui.toast()
    ui.page.wait_for_timeout(500)


@case("RUN-02", "运行", "命令下发与取消回显", touched=("devices",))
def test_run_02(ctx: Ctx, ui: UI) -> None:
    device = ctx.create_device_fixture("cmd")
    device_id = device["deviceId"]
    ui.goto(f"/devices/{device_id}")
    ui.page.locator(".page-title").filter(has_text=device["deviceKey"]).wait_for()
    ui.tab("指令")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="下发指令").first, "下发指令")
    dialog = ui.dialog("下发指令")
    ui.fill(dialog, "服务", "calibrate")
    ui.fill(dialog, "参数（JSON）", '{"offset": 0.1}')
    ui.click_button(dialog, "提交")
    toast = ui.toast("操作成功:")
    match = UUID_RE.search(toast)
    check(match is not None, f"下发结果未返回 commandId: {toast}")
    command_id = match.group(0)
    ui.page.wait_for_timeout(600)
    row = ui.row(command_id)
    state_text = row.inner_text()
    check(
        any(state in state_text for state in ("CREATED", "QUEUED", "SENT", "ACKED", "RUNNING")),
        f"新建命令状态异常: {state_text}",
    )
    row.get_by_role("button", name="取消指令", exact=True).click()
    ui.confirm_box()
    ui.toast()
    ui.page.wait_for_timeout(700)
    check("CANCELED" in ui.row(command_id).inner_text(), "取消后命令状态未变为 CANCELED")


@case("RUN-03", "运行", "命令回执合并并回显终态", touched=("devices",))
def test_run_03(ctx: Ctx, ui: UI) -> None:
    device = ctx.create_device_fixture("cmd-reply")
    device_id = device["deviceId"]
    command = ctx.api.post(
        f"/v1/devices/{device_id}/commands",
        {"service": "calibrate", "params": {"offset": 0.2}, "timeoutMs": 5000},
    )
    command_id = command["commandId"]
    reply = ctx.api.post(
        f"/v1/devices/{device_id}/commands/{command_id}/replies",
        {"state": "succeeded", "deviceTs": now_iso()},
    )
    check(reply.get("state") == "SUCCEEDED", f"回执未推进命令到 SUCCEEDED: {reply}")
    ui.goto(f"/devices/{device_id}")
    ui.page.locator(".page-title").filter(has_text=device["deviceKey"]).wait_for()
    ui.tab("指令")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="下发指令").first, "刷新")
    ui.page.wait_for_timeout(700)
    check("SUCCEEDED" in ui.row(command_id).inner_text(), "回执终态未在控制台回显")


@case("RUN-04", "运行", "命令回执独立详情展示回执明细与终态合并", touched=("devices",))
def test_run_04(ctx: Ctx, ui: UI) -> None:
    device = ctx.create_device_fixture("cmd-reply-detail")
    device_id = device["deviceId"]
    command = ctx.api.post(
        f"/v1/devices/{device_id}/commands",
        {"service": "calibrate", "params": {"offset": 0.3}, "timeoutMs": 5000},
    )
    command_id = command["commandId"]
    first = ctx.api.post(
        f"/v1/devices/{device_id}/commands/{command_id}/replies",
        {"state": "succeeded", "deviceTs": now_iso(), "replyId": f"{PREFIX}-reply-1"},
    )
    check(first.get("state") == "SUCCEEDED", f"首个回执未推进终态: {first}")
    late = ctx.api.post(
        f"/v1/devices/{device_id}/commands/{command_id}/replies",
        {
            "state": "failed",
            "deviceTs": now_iso(),
            "replyId": f"{PREFIX}-reply-2",
            "error": {"reason": "browser-e2e late"},
        },
    )
    check(late.get("state") == "SUCCEEDED", f"迟到回执不应改写终态: {late}")
    check(late.get("lateReply") is True, f"迟到回执未标记 lateReply: {late}")

    ui.goto(f"/devices/{device_id}")
    ui.page.locator(".page-title").filter(has_text=device["deviceKey"]).wait_for()
    ui.tab("指令")
    ui.click_button(ui.page.locator(".el-tab-pane").filter(has_text="下发指令").first, "刷新")
    ui.page.wait_for_timeout(700)
    ui.row(command_id).get_by_role("button", name="回执", exact=True).click()
    ui.page.wait_for_url(re.compile(rf".*/commands/{command_id}$"), timeout=12000)
    ui.page.locator(".page-title").filter(has_text="命令回执详情").wait_for()
    ui.page.locator(".page-header .el-tag").filter(has_text="SUCCEEDED").wait_for()
    page_text = ui.page.locator(".page").inner_text()
    check(command_id in page_text and "SUCCEEDED" in page_text, "回执详情未回显指令终态")
    check("succeeded" in page_text and "failed" in page_text, "回执明细未展示两条回执原文")
    check(ui.page.locator(".el-table__row").count() >= 2, "回执明细行数不足")

    ui.tab("终态合并过程")
    merge_text = ui.page.locator(".page").inner_text()
    check("投递尝试" in merge_text and "回执合并" in merge_text, "终态合并过程未展示时间线")


@case("ALM-01", "事件与告警", "告警列表加载与状态筛选")
def test_alm_01(ctx: Ctx, ui: UI) -> None:
    ui.goto("/alarms", title="事件与告警")
    ui.wait_table()
    check(ui.page.locator(".el-table__row").count() >= 1, "告警列表为空")
    toolbar = ui.page.locator(".toolbar")
    ui.select_index(toolbar, 0, "ACTIVE")
    ui.click_button(toolbar, "查询")
    ui.page.wait_for_timeout(800)
    rows = ui.page.locator(".el-table__row")
    for index in range(rows.count()):
        check("ACTIVE" in rows.nth(index).inner_text(), "ACTIVE 筛选结果包含其他状态")
    ui.click_button(toolbar, "重置")
    ui.page.wait_for_timeout(600)


@case("ALM-02", "事件与告警", "告警确认、静默与恢复并清理测试告警", touched=())
def test_alm_02(ctx: Ctx, ui: UI) -> None:
    device_key = "dev-th-0001"
    device_id = None
    for item in ctx.api.list_all("/v1/devices"):
        if item["deviceKey"] == device_key:
            device_id = item["deviceId"]
            break
    check(device_id is not None, "缺少种子设备 dev-th-0001")
    code = f"{PREFIX}.alarm"
    consumer = ctx.api.get("/v1/ingest/consumer")
    if not consumer.get("running"):
        ctx.api.post("/v1/ingest/consumer/start")
        ctx.add_cleanup("恢复数据消费开关", lambda: ctx.api.post("/v1/ingest/consumer/stop"))
    ctx.add_cleanup(
        f"删除测试告警 {code}",
        lambda: delete_alarm_rows(ctx, code),
    )
    ctx.api.request(
        "POST",
        "/v1/ingest/http/messages",
        {
            "messages": [
                {
                    "eventType": "alarm",
                    "eventKey": code,
                    "level": "critical",
                    "deviceTs": now_iso(),
                    "rawCode": "browser-e2e",
                    "payload": {"temperature": 99, "humidity": 55, "mode": "0"},
                }
            ]
        },
        headers={
            "X-Device-Key": device_key,
            "X-Device-Secret": f"secret:{device_key}",
        },
        expected=(202,),
        auth=False,
    )
    alarm_id = None
    deadline = time.time() + 40
    while time.time() < deadline:
        items = ctx.api.get(f"/v1/alarms?deviceId={device_id}&limit=100")["items"]
        for item in items:
            if item["code"] == code and item["state"] == "ACTIVE":
                alarm_id = item["alarmId"]
                break
        if alarm_id:
            break
        time.sleep(1)
    check(alarm_id is not None, "测试告警未在 40s 内进入告警通道")

    ui.goto("/alarms", title="事件与告警")
    ui.wait_table()
    toolbar = ui.page.locator(".toolbar")
    toolbar.locator('input[placeholder="设备 ID"]').fill(device_id)
    ui.click_button(toolbar, "查询")
    ui.page.wait_for_timeout(800)
    row = ui.row(code)
    check("ACTIVE" in row.inner_text(), "测试告警未显示 ACTIVE")
    row.get_by_role("button", name="确认", exact=True).click()
    ui.confirm_box()
    ui.toast()
    ui.page.wait_for_timeout(800)
    check("ACKED" in ui.row(code).inner_text(), "确认后告警状态未变为 ACKED")

    ui.row(code).get_by_role("button", name="静默", exact=True).click()
    silence = ui.dialog("静默")
    until = (datetime.now(UTC) + timedelta(days=1)).strftime("%Y-%m-%d %H:%M:%S")
    until_input = ui.form_item(silence, "静默截止时间").locator("input").first
    until_input.click()
    until_input.fill(until)
    until_input.press("Enter")
    silence.locator(".el-dialog__header").click()
    silence.locator("textarea").first.fill("browser-e2e 静默")
    ui.click_button(silence, "确认")
    ui.toast()
    ui.page.wait_for_timeout(800)
    check("SUPPRESSED" in ui.row(code).inner_text(), "静默后告警状态未变为 SUPPRESSED")

    ui.row(code).get_by_role("button", name="恢复", exact=True).click()
    ui.reason_prompt("browser-e2e 恢复告警")
    ui.toast()
    ui.page.wait_for_timeout(800)
    check("CLEARED" in ui.row(code).inner_text(), "恢复后告警状态未变为 CLEARED")
    items = ctx.api.get(f"/v1/alarms?deviceId={device_id}&limit=100")["items"]
    check(any(item["alarmId"] == alarm_id and item["state"] == "CLEARED" for item in items), "告警终态未通过 API 校验")


# ---------------------------------------------------------------------------
# 平台：租户 / 审计 / 导出
# ---------------------------------------------------------------------------


@case("ADM-01", "平台", "租户创建、配额回显与详情", touched=("tenants",))
def test_adm_01(ctx: Ctx, ui: UI) -> None:
    name = f"{PREFIX}-tenant"
    ui.goto("/tenants", title="租户与配额")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "新建")
    dialog = ui.dialog("新建租户")
    ui.fill(dialog, "名称", name)
    ui.fill(dialog, "设备数", "321")
    ui.click_button(dialog, "保存")
    ui.toast()
    tenant_id = ctx.find_id("tenants", "name", name)
    ctx.add_cleanup(f"删除测试租户 {name}", lambda: ctx.db.psql(
        f"DELETE FROM tenant_consumption_policy WHERE tenant_id = {quoted(tenant_id)};"
        f"DELETE FROM tenant WHERE tenant_id = {quoted(tenant_id)};"
    ))
    row = ui.row(name)
    check("321" in row.inner_text(), "租户配额未回显")
    row.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    check(name in detail.inner_text() and tenant_id in detail.inner_text(), "租户详情未回显")
    ui.close_dialog()
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=name).count() == 0,
        "删除后租户仍出现在列表",
    )


@case("ADM-02", "平台", "审计日志列表与变更详情")
def test_adm_02(ctx: Ctx, ui: UI) -> None:
    ui.goto("/audit-logs", title="审计日志")
    ui.wait_table()
    rows = ui.page.locator(".el-table__row")
    check(rows.count() >= 1, "审计日志为空")
    rows.first.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    text = detail.inner_text()
    check("prevHash" in text or "哈希" in text, "审计详情缺少哈希信息")
    check("变更前" in text or "before" in text, "审计详情缺少变更前后内容")
    ui.close_dialog()


@case("ADM-03", "平台", "导出任务列表、详情与设备导出创建", touched=("exports",))
def test_adm_03(ctx: Ctx, ui: UI) -> None:
    started = now_iso()
    ui.goto("/exports", title="导出任务")
    ui.wait_table()
    rows = ui.page.locator(".el-table__row")
    check(rows.count() >= 1, "导出任务列表为空")
    rows.first.get_by_role("button", name="详情", exact=True).click()
    detail = ui.dialog("详情")
    check("taskId" in detail.inner_text(), "导出任务详情未回显")
    ui.close_dialog()
    ui.goto("/devices", title="设备列表")
    ui.wait_table()
    ui.click_button(ui.page.locator(".page-header"), "导出")
    ui.toast("导出任务已创建")
    task_id = None
    baseline_exports = ctx.baseline_ids.get("exports", set())
    deadline = time.time() + 20
    while time.time() < deadline:
        for item in ctx.api.list_all("/v1/exports"):
            if item["taskId"] not in baseline_exports and item.get("dataType") == "devices":
                task_id = item["taskId"]
                break
        if task_id:
            break
        time.sleep(1)
    check(task_id is not None, "设备导出任务未创建")
    ctx.add_cleanup(f"删除测试导出任务 {task_id}", lambda: ctx.sql_delete("export_task", "task_id", task_id))
    ui.goto("/exports", title="导出任务")
    ui.wait_table()
    ui.row(task_id)


# ---------------------------------------------------------------------------
# 全站巡检
# ---------------------------------------------------------------------------


@case("ADM-04", "平台", "导出任务取消与删除", touched=("exports",))
def test_adm_04(ctx: Ctx, ui: UI) -> None:
    payload = ctx.token.split(".")[1]
    payload += "=" * (-len(payload) % 4)
    tenant_id = json.loads(base64.urlsafe_b64decode(payload).decode("utf-8"))["tenantId"]
    running_id = str(uuid.uuid4())
    completed_id = str(uuid.uuid4())
    ctx.db.psql(
        "INSERT INTO export_task (task_id, tenant_id, data_type, format, request, status) VALUES "
        f"({quoted(running_id)}, {quoted(tenant_id)}, 'devices', 'json', '{{}}'::jsonb, 'RUNNING');"
        "INSERT INTO export_task (task_id, tenant_id, data_type, format, request, status) VALUES "
        f"({quoted(completed_id)}, {quoted(tenant_id)}, 'devices', 'json', '{{}}'::jsonb, 'COMPLETED');"
    )
    ctx.add_cleanup(
        "删除测试导出任务",
        lambda: ctx.db.psql(
            f"DELETE FROM export_task WHERE task_id IN ({quoted(running_id)}, {quoted(completed_id)});"
        ),
    )
    ui.goto("/exports", title="导出任务")
    ui.wait_table()
    row = ui.row(running_id)
    check("RUNNING" in row.inner_text(), "导出任务行未展示 RUNNING 状态")
    row.get_by_role("button", name="取消", exact=True).click()
    ui.toast("导出任务已取消")
    ui.page.wait_for_timeout(500)
    row = ui.row(running_id)
    check("CANCELED" in row.inner_text(), "取消后导出任务状态未更新")
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=running_id).count() == 0,
        "删除后已取消的导出任务仍出现",
    )
    row = ui.row(completed_id)
    row.get_by_role("button", name="删除", exact=True).click()
    ui.reason_prompt()
    ui.toast()
    ui.page.wait_for_timeout(500)
    check(
        ui.page.locator(".el-table__row").filter(has_text=completed_id).count() == 0,
        "删除后已完成的导出任务仍出现",
    )


@case("SWEEP-01", "巡检", "全部控制台页面渲染无 console error 与失败 /v1 请求")
def test_sweep_01(ctx: Ctx, ui: UI) -> None:
    routes = [
        ("/ops", "运维大盘"),
        ("/devices", "设备列表"),
        ("/vendors", "厂商"),
        ("/device-models", "设备型号"),
        ("/models", "物模型"),
        ("/mappings", "映射"),
        ("/drivers", "驱动"),
        ("/driver-instances", "驱动实例"),
        ("/gateways", "网关"),
        ("/edges", "边缘"),
        ("/alarms", "事件与告警"),
        ("/subscriptions", "订阅"),
        ("/configs", "配置发布"),
        ("/tenants", "租户与配额"),
        ("/audit-logs", "审计日志"),
        ("/exports", "导出任务"),
    ]
    for path, title in routes:
        ui.goto(path, title=title)
        check(bool(ui.page.locator(".page-title").first.inner_text().strip()), f"{path} 页面标题为空")
        check(ui.page.locator(".side-menu").count() == 1, f"{path} 侧边菜单缺失")
        ui.page.wait_for_timeout(200)


# ---------------------------------------------------------------------------
# 签名与清理辅助
# ---------------------------------------------------------------------------


def sign_manifest(
    signing_key: str,
    driver_key: str,
    version: str,
    *,
    entrypoint: str = "python -m browser_e2e_driver",
    runtime: str | None = None,
) -> str:
    manifest: dict[str, Any] = {
        "driverId": driver_key,
        "version": version,
        "protocol": "MOCK",
        "entrypoint": entrypoint,
        "runtime": runtime or f"oci://registry.local/iov/browser-e2e:{version}",
        "ipcVersion": "1",
        "resources": {"cpu": "0.5", "memory": "512Mi"},
        "network": {"allow": []},
        "deviceAccess": {"serial": [], "usb": []},
        "compatibility": {"platform": "*", "models": []},
    }
    canonical = json.dumps(manifest, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    signature = hmac.new(signing_key.encode("utf-8"), canonical, hashlib.sha256).hexdigest()
    manifest["signature"] = {"alg": "hmac-sha256", "value": signature}
    return json.dumps(manifest, ensure_ascii=False, indent=2)


def delete_alarm_rows(ctx: Ctx, code: str) -> None:
    ctx.db.clickhouse(
        f"ALTER TABLE iov.alarm DELETE WHERE code = {quoted(code)} SETTINGS mutations_sync=1"
    )
    ctx.db.clickhouse(
        f"ALTER TABLE iov.event DELETE WHERE event_key = {quoted(code)} SETTINGS mutations_sync=1"
    )


def cleanup_gateway(ctx: Ctx, gateway_id: str) -> None:
    try:
        ctx.api.request("POST", f"/v1/gateways/{gateway_id}/stop", expected=(200,))
    except Exception:  # noqa: BLE001 - 已停止或已删除
        pass
    try:
        ctx.api.request("DELETE", f"/v1/gateways/{gateway_id}", expected=(204,))
    except Exception:  # noqa: BLE001 - 兜底按精确 ID 清理
        ctx.db.psql(f"DELETE FROM gateway_instance WHERE gateway_id = {quoted(safe(gateway_id))}")


def cleanup_edge(ctx: Ctx, edge_id: str) -> None:
    try:
        ctx.api.request("DELETE", f"/v1/edges/{edge_id}", expected=(204,))
    except Exception:  # noqa: BLE001 - 兜底按精确 ID 清理
        ctx.db.psql(f"DELETE FROM edge_agent WHERE edge_id = {quoted(safe(edge_id))}")


def cleanup_runtime_driver(ctx: Ctx, driver_id: str, instance_id: str) -> None:
    try:
        ctx.api.request("POST", f"/v1/driver-instances/{instance_id}/stop", expected=(200,))
    except Exception:  # noqa: BLE001 - 实例可能已停止
        pass
    ctx.db.psql(
        f"DELETE FROM driver_health WHERE instance_id = {quoted(safe(instance_id))};"
        f"DELETE FROM driver_instance WHERE instance_id = {quoted(safe(instance_id))};"
        f"DELETE FROM driver_version WHERE driver_id = {quoted(safe(driver_id))};"
        f"DELETE FROM driver WHERE driver_id = {quoted(safe(driver_id))}"
    )


# ---------------------------------------------------------------------------
# 执行器
# ---------------------------------------------------------------------------


def wait_ready(api: Api, timeout_s: int) -> None:
    deadline = time.time() + timeout_s
    last_error = ""
    while time.time() < deadline:
        try:
            api.get("/healthz", auth=False)
            api.get("/readyz", auth=False)
            return
        except Exception as exc:  # noqa: BLE001 - 就绪探测
            last_error = str(exc)
            time.sleep(2)
    raise SystemExit(f"后端未就绪: {last_error}")


def backup_environment(ctx: Ctx, skip_pg_dump: bool) -> Path:
    backup_dir = ctx.artifacts / "backup"
    backup_dir.mkdir(parents=True, exist_ok=True)
    (backup_dir / "baseline.json").write_text(
        json.dumps(ctx.baseline, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    if not skip_pg_dump:
        ctx.db.pg_dump(backup_dir / "postgres.sql")
        ctx.db.ch_dump(backup_dir / "clickhouse-alarm.tsv")
    return backup_dir


def case_artifacts(ctx: Ctx, case_id: str) -> Path:
    path = ctx.artifacts / "cases" / case_id
    path.mkdir(parents=True, exist_ok=True)
    return path


def run_case(ctx: Ctx, case: Case, browser: Any, context: BrowserContext) -> CaseResult:
    started = time.time()
    ctx.capture = Capture()
    ctx.cleanups = []
    page = context.new_page()
    page.set_default_timeout(15000)

    def on_console(message: Any) -> None:
        if message.type == "error":
            ctx.capture.console_errors.append(message.text)

    def on_page_error(error: Any) -> None:
        ctx.capture.page_errors.append(str(error))

    def on_response(response: Any) -> None:
        try:
            url = response.url
            if response.status >= 400 and ("/v1/" in url or url.endswith("/readyz") or url.endswith("/metrics")):
                ctx.capture.http_errors.append(f"{response.status} {response.request.method} {url}")
        except Exception:  # noqa: BLE001 - 监听器不应打断用例
            pass

    def on_request_failed(request: Any) -> None:
        try:
            if "/v1/" in request.url:
                ctx.capture.http_errors.append(f"FAILED {request.method} {request.url} {request.failure}")
        except Exception:  # noqa: BLE001
            pass

    page.on("console", on_console)
    page.on("pageerror", on_page_error)
    page.on("response", on_response)
    page.on("requestfailed", on_request_failed)
    ui = UI(ctx, page, ctx.capture)
    error: str | None = None
    screenshot: str | None = None
    console_log: str | None = None
    cleanup_errors: list[str] = []

    try:
        if case.case_id not in ("LOGIN-01", "LOGIN-02"):
            ui.ensure_session()
        case.fn(ctx, ui)
    except Exception as exc:  # noqa: BLE001 - 逐条隔离
        error = f"{type(exc).__name__}: {exc}"
        if not isinstance(exc, (CaseError, PlaywrightTimeoutError, PlaywrightError)):
            error += "\n" + traceback.format_exc(limit=3)
    finally:
        cleanup_errors = ctx.run_cleanups()
        if cleanup_errors and not error:
            error = "清理失败: " + "; ".join(cleanup_errors[:3])
        if not error:
            try:
                if case.touched:
                    ctx.verify_restored(case.touched)
                ctx.assert_no_prefix_leftovers()
            except Exception as exc:  # noqa: BLE001
                error = f"恢复校验失败: {type(exc).__name__}: {exc}"
        if not error:
            bad_http = [
                item
                for item in ctx.capture.http_errors
                if not any(token in item for token in case.allow_http)
            ]
            bad_console = [
                item
                for item in ctx.capture.console_errors
                if not any(token in item for token in case.allow_console)
            ]
            if ctx.capture.page_errors:
                error = "页面 JS 异常: " + "; ".join(ctx.capture.page_errors[:3])
            elif bad_http:
                error = "失败的 /v1 请求: " + "; ".join(bad_http[:3])
            elif bad_console:
                error = "console error: " + "; ".join(bad_console[:3])
        if error:
            artifacts = case_artifacts(ctx, case.case_id)
            try:
                shot = artifacts / "failure.png"
                page.screenshot(path=str(shot), full_page=True)
                screenshot = str(shot)
            except Exception:  # noqa: BLE001
                screenshot = None
            log_path = artifacts / "console.json"
            log_path.write_text(
                json.dumps(
                    {
                        "url": page.url,
                        "consoleErrors": ctx.capture.console_errors,
                        "pageErrors": ctx.capture.page_errors,
                        "httpErrors": ctx.capture.http_errors,
                        "cleanupErrors": cleanup_errors,
                        "error": error,
                    },
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
            console_log = str(log_path)
        try:
            page.close()
        except Exception:  # noqa: BLE001
            pass

    elapsed = int((time.time() - started) * 1000)
    return CaseResult(
        case_id=case.case_id,
        group=case.group,
        title=case.title,
        status="PASS" if not error else "FAIL",
        elapsed_ms=elapsed,
        error=error,
        cleanup_errors=cleanup_errors,
        screenshot=screenshot,
        console_log=console_log,
    )


def write_markdown_report(path: Path, results: list[CaseResult], duration: float, args: argparse.Namespace) -> None:
    passed = sum(1 for item in results if item.status == "PASS")
    lines = [
        "# IOV-SDK 控制台浏览器 E2E 结果",
        "",
        f"- 运行 ID：`{RUN_ID}`",
        f"- 控制台：{args.console_url}",
        f"- 开始时间：{datetime.now(UTC).isoformat()}",
        f"- 用例：{len(results)} 条，通过 {passed}，失败 {len(results) - passed}，耗时 {duration:.1f}s",
        "",
        "| 用例 | 分组 | 标题 | 结果 | 耗时(ms) |",
        "| --- | --- | --- | --- | --- |",
    ]
    for item in results:
        lines.append(
            f"| {item.case_id} | {item.group} | {item.title} | {item.status} | {item.elapsed_ms} |"
        )
    failures = [item for item in results if item.status == "FAIL"]
    if failures:
        lines += ["", "## 失败项", ""]
        for item in failures:
            lines.append(f"### {item.case_id} {item.title}")
            lines.append("")
            lines.append("```")
            lines.append(item.error or "")
            lines.append("```")
            if item.cleanup_errors:
                lines.append("清理异常：")
                lines.append("```")
                lines.extend(item.cleanup_errors)
                lines.append("```")
            if item.screenshot:
                lines.append(f"截图：`{item.screenshot}`")
            if item.console_log:
                lines.append(f"日志：`{item.console_log}`")
            lines.append("")
    path.write_text("\n".join(lines), encoding="utf-8")


def main(argv: list[str]) -> int:
    parser = argparse.ArgumentParser(description="IOV-SDK 控制台真实浏览器端到端测试")
    parser.add_argument("--console-url", default="http://127.0.0.1:8088")
    parser.add_argument("--backend-url", default="http://127.0.0.1:8081")
    parser.add_argument("--token-file", default=str(REPO_ROOT / "backend" / "deploy" / "console.jwt"))
    parser.add_argument("--token", default="")
    parser.add_argument("--driver-signing-key", default="")
    parser.add_argument("--env-file", default=str(REPO_ROOT / "backend" / "deploy" / "iov.env"))
    parser.add_argument("--artifacts-dir", default=str(DEFAULT_ARTIFACTS))
    parser.add_argument("--json-report", default="")
    parser.add_argument("--markdown-report", default="")
    parser.add_argument("--only", default="")
    parser.add_argument("--headed", action="store_true")
    parser.add_argument("--slow-mo", type=int, default=0)
    parser.add_argument(
        "--channel",
        default="",
        help="浏览器通道（chrome/msedge）；留空优先使用 Playwright 自带 Chromium，缺失时回退系统 Chrome",
    )
    parser.add_argument("--wait-ready", type=int, default=120)
    parser.add_argument("--skip-backup", action="store_true")
    args = parser.parse_args(argv)

    token = args.token.strip()
    if not token:
        token_path = Path(args.token_file)
        if not token_path.exists():
            print(f"缺少控制台令牌文件: {token_path}", file=sys.stderr)
            return 2
        token = token_path.read_text(encoding="utf-8").strip()
    env_values = read_env_file(Path(args.env_file))
    signing_key = args.driver_signing_key or env_values.get("IOV_DRIVER_SIGNING_KEY", "")
    if not signing_key:
        print("缺少驱动签名密钥（--driver-signing-key 或 iov.env IOV_DRIVER_SIGNING_KEY）", file=sys.stderr)
        return 2

    artifacts = Path(args.artifacts_dir) / RUN_ID
    artifacts.mkdir(parents=True, exist_ok=True)
    db = Database(REPO_ROOT)
    api = Api(args.backend_url, token)
    ctx = Ctx(
        console_url=args.console_url,
        backend_url=args.backend_url,
        token=token,
        api=api,
        db=db,
        artifacts=artifacts,
        driver_signing_key=signing_key,
        headed=args.headed,
        slow_mo=args.slow_mo,
    )

    print(f"IOV 控制台浏览器 E2E 开始 console={args.console_url} runId={RUN_ID}", flush=True)
    wait_ready(api, args.wait_ready)
    print("后端就绪，采集环境基线并备份测试数据", flush=True)
    ctx.snapshot()
    backup_dir = backup_environment(ctx, args.skip_backup)
    print(f"基线/备份目录: {backup_dir}", flush=True)

    selected = {item.strip() for item in args.only.split(",") if item.strip()}
    cases = [item for item in CASES if not selected or item.case_id in selected]
    print(f"用例数: {len(cases)}", flush=True)

    results: list[CaseResult] = []
    started = time.time()
    with sync_playwright() as playwright:
        if args.channel:
            browser = playwright.chromium.launch(
                channel=args.channel, headless=not args.headed, slow_mo=args.slow_mo
            )
        else:
            try:
                browser = playwright.chromium.launch(headless=not args.headed, slow_mo=args.slow_mo)
            except PlaywrightError as exc:
                print(f"Playwright 自带 Chromium 不可用（{exc}），回退系统 Chrome", flush=True)
                browser = playwright.chromium.launch(
                    channel="chrome", headless=not args.headed, slow_mo=args.slow_mo
                )
        main_context: BrowserContext | None = None
        for case in cases:
            if case.case_id in ("LOGIN-01", "LOGIN-02"):
                context = browser.new_context(
                    locale="zh-CN", timezone_id="Asia/Shanghai", viewport={"width": 1500, "height": 940}
                )
                result = run_case(ctx, case, browser, context)
                context.close()
            else:
                if main_context is None:
                    main_context = browser.new_context(
                        locale="zh-CN", timezone_id="Asia/Shanghai", viewport={"width": 1500, "height": 940}
                    )
                result = run_case(ctx, case, browser, main_context)
            results.append(result)
            if result.status == "PASS":
                print(f"[PASS] {case.case_id} {case.title} ({result.elapsed_ms}ms)", flush=True)
            else:
                print(f"[FAIL] {case.case_id} {case.title} ({result.elapsed_ms}ms)", flush=True)
                print(f"       {result.error}", flush=True)
        if main_context is not None:
            main_context.close()
        browser.close()

    duration = time.time() - started
    passed = sum(1 for item in results if item.status == "PASS")
    failed = [item for item in results if item.status == "FAIL"]
    print("\n=============== 控制台浏览器 E2E 汇总 ===============", flush=True)
    print(f"总计 {len(results)} | 通过 {passed} | 失败 {len(failed)} | 耗时 {duration:.1f}s", flush=True)
    for item in failed:
        first = (item.error or "").splitlines()[0]
        print(f" - {item.case_id} {item.title}: {first}", flush=True)
    print(f"产物目录: {artifacts}", flush=True)

    if args.json_report:
        report = {
            "runId": RUN_ID,
            "consoleUrl": args.console_url,
            "backendUrl": args.backend_url,
            "startedAt": now_iso(),
            "summary": {
                "total": len(results),
                "passed": passed,
                "failed": len(failed),
                "durationSeconds": round(duration, 1),
            },
            "artifactsDir": str(artifacts),
            "cases": [
                {
                    "caseId": item.case_id,
                    "group": item.group,
                    "title": item.title,
                    "status": item.status,
                    "elapsedMs": item.elapsed_ms,
                    "error": item.error,
                    "cleanupErrors": item.cleanup_errors,
                    "screenshot": item.screenshot,
                    "consoleLog": item.console_log,
                }
                for item in results
            ],
        }
        Path(args.json_report).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        print(f"JSON 报告已写入 {args.json_report}", flush=True)
    if args.markdown_report:
        write_markdown_report(Path(args.markdown_report), results, duration, args)
        print(f"Markdown 报告已写入 {args.markdown_report}", flush=True)

    return 0 if not failed else 1


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
