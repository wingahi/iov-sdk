# IOV-SDK 统一设备接入中间件

> 位于设备/网关与业务系统之间，把厂商私有协议、字段、单位、状态码收敛到适配器与映射层。仓库已实现平台核心 REST API、Vue 3 控制台、单机 Docker Compose、种子数据与端到端测试；南向协议网关（MQTT/HTTP/私有 TCP/SIP/Modbus/OPC UA）已内置但运行时默认关闭；驱动 OCI 运行时（拉取校验、沙箱启停、IPC、崩溃熔断、健康采集）已实现，支持 Docker 与受限进程两种后端；多 Cell/Kubernetes 部署未实现。

## 简介

仓库包含四部分：

| 目录 | 内容 |
| --- | --- |
| `backend/` | Python 3.11+ / FastAPI 平台核心：目录、物模型、映射、驱动治理、指令、事件告警、数据查询导出、IAM/租户/审计、可靠性组件 |
| `frontend/` | Vue 3 + Vite + Element Plus 控制台，22 个路由页面 |
| `docker-compose.yml` | PostgreSQL、Redis、Redpanda、ClickHouse、SeaweedFS、CRL 同步、bootstrap、backend、frontend（Nginx 托管控制台） |
| `tests/e2e/` | Python 标准库实现的 131 条端到端接口/运行时用例 |

配套文档：需求见 [02-需求文档](docs/02-需求文档.md)，设计见 [04-总体设计](docs/04-总体设计.md)（v4.2）与 [05-详细设计](docs/05-详细设计.md)（v1.3），评审见 [06](docs/06-可靠性评审.md)/[07](docs/07-总体设计与详细设计评审.md)/[08](docs/08-需求与设计深度评审.md)/[09-复核检查清单](docs/09-复核检查清单.md)（v1.3），测试用例见 [10-端到端测试用例](docs/10-端到端测试用例.md)。

接入使用文档：[11-北向接入使用文档](docs/11-北向接入使用文档.md)（业务系统调用 REST/订阅/导出的实际操作）与 [12-南向接入使用文档](docs/12-南向接入使用文档.md)（网关、驱动、边缘代理与设备接入的实际操作与未实现边界）。这两份文档以仓库代码为准，未实现的协议与能力已逐项标注。

**当前边界**：业务接口、控制台、单机部署与接口级 E2E 已落地；真实设备接入链路尚未落地，详见[平台介绍](#平台介绍)的状态矩阵。

## 核心特色

1. **驱动契约、沙箱与运行时**：异步 Python 驱动 SPI（`info/init/connect/disconnect/collect/write/subscribe/health/dispose`），manifest 描述资源、网络白名单、设备访问与兼容版本；运行时完成 OCI 拉取/digest 校验、Docker/受限进程沙箱、版本化 IPC、健康采集与崩溃熔断。见 [spi.py](backend/src/iov_sdk/modules/driver/spi.py)、[manifest.py](backend/src/iov_sdk/modules/driver/manifest.py)、[runtime.py](backend/src/iov_sdk/modules/driver/runtime.py)、[sandbox/](backend/src/iov_sdk/modules/sandbox/)。
2. **物模型与版本化映射**：物模型支持版本与发布；映射编译使用 AST 白名单，执行时逐字段校验类型、单位、枚举，失败写待治理记录。见 [model_service.py](backend/src/iov_sdk/modules/model_service.py)、[compiler.py](backend/src/iov_sdk/modules/mapping/compiler.py)、[engine.py](backend/src/iov_sdk/modules/mapping/engine.py)。
3. **设备生命周期单一写者**：状态转移集中在一个服务，携带 `reason/actor/epoch`，其他模块只读投影。见 [lifecycle.py](backend/src/iov_sdk/modules/lifecycle.py)。
4. **指令幂等、Outbox 与回执**：指令支持幂等键与参数哈希，持久化 Outbox 后异步投递；设备 mTLS 与网关 `command:reply` 两条回执入口按 commandId/幂等键关联，按状态机合并，支持乱序、去重、取消、超时扫描与迟到回执统计。见 [command/service.py](backend/src/iov_sdk/modules/command/service.py)、[state_machine.py](backend/src/iov_sdk/modules/command/state_machine.py)、[command_reply.py](backend/src/iov_sdk/api/routers/command_reply.py)。
5. **事件、告警与订阅**：标准事件与告警查询、确认/清除/抑制；订阅支持 MQTT/Webhook，Webhook 出网做私网地址拦截与 HMAC 签名。见 [event_service.py](backend/src/iov_sdk/modules/stream/event_service.py)。
6. **多租户、RBAC 与审计**：JWT（HS256/JWKS/本地 PEM）与 AK/SK 认证；角色权限矩阵、租户隔离、QPS 配额；审计日志按租户形成 HMAC 哈希链。见 [rbac.py](backend/src/iov_sdk/modules/iam/rbac.py)、[tokens.py](backend/src/iov_sdk/modules/iam/tokens.py)、[audit.py](backend/src/iov_sdk/infra/repo/audit.py)。
7. **显式失败**：缺少数据库、Redis、Kafka、ClickHouse、S3、签名密钥、Cell/Region 等配置时拒绝启动；依赖不可用返回 `SYS_DEPENDENCY_UNAVAILABLE`；未登记错误码在构造时抛错。见 [settings.py](backend/src/iov_sdk/settings.py)、[errors.py](backend/src/iov_sdk/kernel/errors.py)。
8. **可靠性骨架**：已有路由表、连接寻址、准入限速、降级管理、Cell 接管与区域自治代码，并暴露 `readyz` 与连接寻址接口；跨 Cell 真实部署与故障切换演练不在仓库内。见 [reliability/](backend/src/iov_sdk/reliability/)。
9. **可操作的控制台**：覆盖运维大盘、设备/厂商/型号、物模型、映射调试、驱动、驱动实例、网关、边缘、配置发布、告警、命令回执详情、订阅、租户、审计与导出；中英文 i18n；JWT 粘贴登录。见 [router/index.ts](frontend/src/router/index.ts)。
10. **可重复的本地环境**：初始化脚本幂等建表、建 Topic/Bucket、写演示数据；部署校验覆盖接口、审计链、ClickHouse、Kafka、S3；E2E 输出通过/失败统计与 JSON 报告。见 [seed.py](backend/deploy/seed.py)、[verify.py](backend/deploy/verify.py)、[run_e2e.py](tests/e2e/run_e2e.py)。

## 案例教程

`backend/deploy/seed.py` 写入一套固定 UUID、`ON CONFLICT DO NOTHING` 的“智慧院区”演示数据：

| 对象 | 内容 |
| --- | --- |
| 租户 | 演示租户 `42f9192b-caad-568b-aae8-907381ff9729`、试点租户 `46eef092-d942-5dda-9938-d567bc6b75b9` |
| 厂商/型号 | ACME 影像、Bosch 传感、海康接入、试点厂商；4K 摄像机、77GHz 雷达、LTE 网关、温湿度传感器、试点网关 |
| 设备 | 14 台，覆盖 `ACTIVE/DEGRADED/OFFLINE/REGISTERED/MIGRATING/RETIRED` |
| 驱动 | ONVIF、MQTT、GB28181、试点驱动，含版本与健康记录 |
| 治理 | 物模型、映射、5 条不同状态指令、3 个配置版本、待治理记录、导入任务 |
| 运行时 | 3 条订阅、ClickHouse 遥测样本、告警样本、DLQ 样本 |
| 安全 | 两个租户的审计哈希链、脱敏策略、设备凭证 |

使用方式：在运维大盘查看 `readyz` 与路由/降级信息；在设备页按状态/站点/Cell 筛选；在映射调试页验证字段转换；在告警页执行确认/清除；在审计页查看哈希链；在导出页创建任务并获取预签名地址（浏览器需能访问 `IOV_S3_PUBLIC_ENDPOINT`）。

仓库没有独立案例子项目、Notebook 或一键业务 Demo；上述种子数据是当前最接近案例教程的资产，[10-端到端测试用例](docs/10-端到端测试用例.md)是测试集合而非业务教学。真实设备案例需打开网关运行时并准备外部 Broker/设备；无设备时可用 `simulate=true` 验证编解码。

## 业务架构

```mermaid
flowchart TB
    DEV[设备 / 网关 / 摄像头] --> GW[协议网关 MQTT/HTTP/TCP/SIP/Modbus/OPC UA]
    GW -.-> DRV[驱动 SPI + 沙箱策略]
    DRV --> NORM[流式归一]
    NORM --> RP[(Redpanda)]
    RP --> CH[(ClickHouse)]
    REG[设备目录] --> PG[(PostgreSQL)]
    MODEL[物模型 / 映射] --> PG
    CMD[指令 / Outbox] --> PG
    CMD --> RP
    EVT[事件 / 告警 / 订阅] --> CH
    IAM[身份 / 租户 / 审计] --> PG
    IAM --> RD[(Redis)]
    CH --> OBJ[(S3 / SeaweedFS)]
    API[REST / OpenAPI] --> CONSOLE[Vue 3 控制台]
    REG --> API
    MODEL --> API
    CMD --> API
    EVT --> API
```

| 业务域 | 职责 | 接口前缀 | 代码落点 |
| --- | --- | --- | --- |
| 设备目录 | 厂商、型号、设备、标签、版本、替换、导入/导出、软删除 | `/v1/vendors`、`/v1/device-models`、`/v1/devices` | [catalog.py](backend/src/iov_sdk/api/routers/catalog.py) |
| 治理 | 物模型版本与发布、映射、驱动注册/升级/回滚、配置发布/回滚 | `/v1/models`、`/v1/mappings`、`/v1/drivers`、`/v1/configs` | [governance.py](backend/src/iov_sdk/api/routers/governance.py) |
| 运行时 | 指令、属性读写、服务调用、事件、告警、订阅 | `/v1/devices/{id}/...`、`/v1/alarms`、`/v1/subscriptions` | [runtime.py](backend/src/iov_sdk/api/routers/runtime.py) |
| 平台管理 | 租户、审计日志、异步导出 | `/v1/tenants`、`/v1/audit-logs`、`/v1/exports` | [admin.py](backend/src/iov_sdk/api/routers/admin.py) |
| 系统 | 存活、就绪、指标、连接寻址 | `/healthz`、`/readyz`、`/metrics`、`/v1/connection/address` | [system.py](backend/src/iov_sdk/api/routers/system.py) |

- **控制面**：目录、模型、映射、驱动、配置、租户、审计，低 QPS、强一致，写入 PostgreSQL。
- **数据面**：连接寻址、指令 Outbox、事件归一、查询与导出，使用 Redpanda/ClickHouse/S3。
- **Cell**：代码有路由环、overlay、last-known Cell 与接管编排；Compose 只启动一个后端实例，`cell-b` 仅为种子元数据。`QueryRouter` 有并发 fan-out、单 Cell 超时与 `partial=true`，但 `client_for` 对所有 Cell 返回同一个 ClickHouse 客户端。

数据与一致性：元数据在 PostgreSQL（[001_init.sql](backend/migrations/001_init.sql)）；事件/告警在 ClickHouse（[002_clickhouse.sql](backend/migrations/002_clickhouse.sql)）；Topic 为 `iov.raw`、`iov.std`、`iov.alarm`、`iov.cmd`、`iov.dlq`、`iov.audit`；对象存储为 SeaweedFS S3 Gateway；指令用幂等键 + 参数哈希，ClickHouse 写入用 `insert_deduplication_token=eventId`。

## 系统部署

| 服务 | 镜像/实现 | 宿主端口 | 作用 |
| --- | --- | --- | --- |
| `postgres` | postgres:15-alpine | 5432 | 元数据、指令、审计、租户 |
| `redis` | redis:7-alpine | 6379 | 鉴权缓存、QPS 限流、路由/租约辅助 |
| `redpanda` | redpandadata/redpanda | 9092 | Kafka 兼容消息总线 |
| `clickhouse` | clickhouse-server 24.8 | 8123、9000 | 事件、告警、DLQ |
| `objectstore` | SeaweedFS | 9002（S3）、9003（Master） | 原始报文、归档、导出 |
| `crl-sync` | redis:7-alpine | — | 每 5 分钟刷新 CRL 时间戳 |
| `bootstrap` | 后端镜像 | — | 一次性建表、建 Topic/Bucket、写种子数据 |
| `console-token` | 后端镜像 | — | 一次性签发本地控制台 JWT（默认开启，`IOV_CONSOLE_TOKEN_ENABLED=false` 关闭） |
| `backend` | 后端镜像 | 8081 → 8080 | FastAPI 平台核心 |
| `frontend` | 前端镜像（Nginx） | 8088 → 80 | Vue 控制台静态托管，并同源反代 `/v1` 等端点 |

```bash
cp backend/deploy/iov.env.example backend/deploy/iov.env
docker compose up -d --build

curl -s http://127.0.0.1:8081/healthz
curl -s http://127.0.0.1:8081/readyz
curl -s http://127.0.0.1:8088/healthz      # 经 frontend Nginx 反代到 backend
docker compose exec -T backend python /app/deploy/verify.py
```

控制台地址为 `http://127.0.0.1:8088`（history 路由，刷新 `/ops` 等子路由不会 404）；浏览器只需访问该端口，`/v1`、`/healthz`、`/readyz`、`/metrics` 由同一 Nginx 反代到容器内 `backend:8080`，因此不存在跨域问题。

### 控制台 JWT（本地开发自动签发）

`docker compose up -d` 会额外运行一次性服务 `console-token`：等 `backend` 健康后调用 [mint_token.py](backend/deploy/mint_token.py)，为 `demo-admin`（种子演示租户 `42f9192b-caad-568b-aae8-907381ff9729`、角色 `platform_admin`）签发 HS256 JWT，默认有效期 24 小时。该服务**只签发、不自动登录**，控制台仍需手动粘贴 token，前端与登录逻辑不受影响。

```bash
# 从服务日志取 token（显著分隔格式，token= 为独立一行）
docker compose logs --no-color console-token | sed -n 's/^.*token=//p' | head -1
# 或直接读取宿主机文件（已加入 .gitignore）
cat backend/deploy/console.jwt
```

关闭方式：启动前设置 `IOV_CONSOLE_TOKEN_ENABLED=false`（可写入项目根 `.env`，或 `IOV_CONSOLE_TOKEN_ENABLED=false docker compose up -d`），服务会打印一行提示后以退出码 0 结束，不影响其他服务。可选参数：`IOV_CONSOLE_TOKEN_SUB`、`IOV_CONSOLE_TOKEN_TENANT_ID`、`IOV_CONSOLE_TOKEN_ROLES`、`IOV_CONSOLE_TOKEN_EXPIRES_HOURS`。

> 安全提示：该 token 持有 `platform_admin` 权限，使用 `backend/deploy/iov.env` 中的演示密钥签发，仅供本地开发便利。生产部署必须设置 `IOV_CONSOLE_TOKEN_ENABLED=false`，并改用企业 IdP 签发 token。

`backend/deploy/iov.env` 不入库，缺失会导致 Compose 启动失败。默认 `IOV_STRICT_STARTUP=true`：数据库、Redis、Kafka、ClickHouse、S3、对象存储密钥、审计/配置/驱动签名密钥、JWT 验签材料、`cell_id`、`region` 任一缺失都会拒绝启动。完整变量见 [iov.env.example](backend/deploy/iov.env.example)，分层样例见 [app.example.yaml](backend/config/app.example.yaml)。

当前部署边界：只有单机 Compose，没有 Kubernetes/Helm、多 AZ/地域/ Cell 清单；依赖端口默认发布到 `0.0.0.0`，仅适合本地开发；除控制台 Nginx 外没有统一的 TLS 入口、WAF、备份/恢复、镜像扫描与 SBOM；后端为开发镜像，未做非 root 加固。

## 服务支持

仓库没有工单系统、SLA、值班表或支持门户。可用的诊断手段：

| 场景 | 手段 |
| --- | --- |
| 进程存活 | `GET /healthz` 返回 `{"status":"ok"}` |
| 依赖就绪 | `GET /readyz` 返回 `cellId/region/degradeLevel/routingTableVersion/routingCacheAgeSeconds` |
| 指标 | `GET /metrics`，Prometheus 文本格式 |
| 部署联调 | `docker compose exec -T backend python /app/deploy/verify.py` |
| 接口回归 | `python3 tests/e2e/run_e2e.py --json-report /tmp/iov-e2e.json` |
| 审计链 | `verify.py` 在容器内校验哈希链整体有效性 |

| 现象 | 可能原因 | 处理 |
| --- | --- | --- |
| 启动提示“配置缺失，拒绝启动” | 未复制或未填写 `iov.env` | 按错误补齐变量，不要关闭 `strict_startup` |
| `503 SYS_DEPENDENCY_UNAVAILABLE` | PG/Redis/Kafka/ClickHouse/S3 不可用 | 查看 `docker compose ps` 与 `logs backend` |
| `401 AUTH_INVALID_TOKEN` | JWT 密钥、`iss`、`aud` 或验签模式不匹配 | 检查 `IOV_JWT_VERIFY_MODE`、`IOV_JWT_HS256_SECRET`、`IOV_JWT_ISSUER`、`IOV_JWT_AUDIENCE` |
| 控制台 403 | 角色缺少页面权限 | 检查 JWT 的 `roles` 与 [rbac.py](backend/src/iov_sdk/modules/iam/rbac.py) |
| 导出下载 403 | 预签名 Host 与浏览器地址不一致 | 设置 `IOV_S3_PUBLIC_ENDPOINT` 后重启后端 |
| E2E 全部 401 | 脚本默认密钥与 `iov.env.example` 不一致 | 显式传 `--jwt-secret iov-dev-jwt-hs256-secret-change-me-32bytes` |

演示密钥仅用于本地联调，生产必须替换并接入 KMS/Vault。

## 工具矩阵

| 工具 | 用途 | 使用方式 | 状态 |
| --- | --- | --- | --- |
| `backend/deploy/seed.py` | 幂等建表、建 Topic/Bucket、写演示数据 | 由 `bootstrap` 执行；可 `docker compose run --rm bootstrap` 重跑 | 可用 |
| `backend/deploy/verify.py` | 接口、分页、CH/Kafka/S3、审计链、JWT 双模式校验 | `docker compose exec -T backend python /app/deploy/verify.py` | 可用 |
| `backend/deploy/mint_token.py` | 签发本地 HS256 JWT（也可加 `--out-file` 落盘） | 容器内 `python /app/deploy/mint_token.py --tenant-id <uuid> --roles platform_admin`；Compose 启动时由 `console-token` 自动执行 | 可用 |
| `tests/e2e/run_e2e.py` | 131 条端到端接口/运行时用例 | `python3 tests/e2e/run_e2e.py --json-report /tmp/e2e.json` | 可用 |
| `modules/testkit/replay.py` | 映射回放与一致性断言 | 作为 Python 库调用 | 仅库 |
| `backend/migrations/*.sql` | PostgreSQL/ClickHouse DDL | 由 `seed.py` 应用 | 可用 |
| `GET /metrics` | Prometheus 指标 | 直接抓取 | 可用 |
| `docs/09-复核检查清单.md` | 设计文档复核清单（7 组 53 项） | 人工逐项核对 | 文档工具 |
| `frontend` npm scripts | 开发、类型检查、构建 | `npm run dev/typecheck/build` | 可用 |

没有统一 CLI、`Makefile`、Helm 插件、驱动打包工具或 CI 配置。

## 构建

后端要求 Python 3.11+，依赖见 [pyproject.toml](backend/pyproject.toml)：

```bash
cd backend
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
iov-api

# 或构建镜像
docker build -t iov-sdk-backend:local backend
```

镜像入口为 `iov-api`，监听容器 `8080`，基于 `python:3.11-slim`，属于开发镜像。

前端要求 Node.js 20.19+（Vite 7），依赖锁定在 [package-lock.json](frontend/package-lock.json)：

```bash
cd frontend
npm ci
npm run typecheck   # vue-tsc --noEmit
npm run dev         # 5173，代理 /v1 等到 127.0.0.1:8081
npm run build       # 类型检查 + 产出 frontend/dist

# 或构建镜像（多阶段：node 构建 + nginx 运行），构建参数默认 VITE_API_BASE 留空走同源
docker build --build-arg VITE_API_BASE= -t iov-sdk-frontend:local frontend
```

镜像运行阶段只包含 Nginx 与 `dist`，配置见 [nginx.conf](frontend/deploy/nginx.conf)：SPA fallback、静态资源强缓存、gzip，以及 `/v1`、`/healthz`、`/readyz`、`/metrics` 到 `backend:8080` 的反代（超时与 1 MiB 请求体上限对齐后端）。

静态检查：

```bash
cd backend
ruff check src deploy
mypy src
```

仓库没有单元测试、集成测试框架或 CI；唯一自动化测试是 `tests/e2e/run_e2e.py`。`frontend/dist` 被 `.gitignore` 忽略。

## 参与设计

```text
01 现状调研 → 02 需求 → 03 可行性 → 04 总体设计 → 05 详细设计
                                      ↓
                         06/07/08 评审 → 09 复核检查清单 → 10 测试用例 → 代码
```

1. 先改需求再改设计：范围与非目标以 02 为准，总体设计以 04 为准，接口/错误码/数据结构以 05 为准。
2. 保持版本一致：04 为 v4.2、05 为 v1.3、09 为 v1.3；无版本后缀的文件是规范源，带版本后缀的是同步副本。
3. 接口变更同步三处：05 §4.3、05 §0.3/§4.7、`api/routers/` 与 `kernel/errors.py`。
4. 新增错误码必须登记到 `ERROR_SPECS`，否则 `AppError` 构造时抛 `ValueError`。
5. 评审用 09 清单闭环，P0 `FAIL` 不得判通过；修改记录写入 08/09。

仓库没有 `CONTRIBUTING.md`、`CODEOWNERS`、RFC 模板或评审机器人，上述为文档约定。

## 插件开发

“插件”指驱动。平台通过 SPI 与 manifest 治理驱动，不把厂商 SDK 链接进平台进程。

```python
from iov_sdk.modules.driver.spi import DeviceDriver, DriverContext, CommandResult


class MyDriver(DeviceDriver):
    async def info(self) -> dict: ...
    async def init(self, ctx: DriverContext) -> None: ...
    async def connect(self, device_id: str) -> None: ...
    async def disconnect(self, device_id: str) -> None: ...
    async def collect(self, device_id: str, keys: list[str]) -> list[dict]: ...
    async def write(self, device_id: str, service: str, params: dict) -> CommandResult: ...
    async def subscribe(self, device_id: str, handler) -> None: ...
    async def health(self, device_id: str) -> dict: ...
    async def dispose(self) -> None: ...
```

`spi_contract_check(MyDriver)` 可检查缺失方法。manifest 字段以 [contracts/governance.py](backend/src/iov_sdk/contracts/governance.py) 的 `DriverManifest` 为准：

```yaml
driverId: my-driver
version: 1.0.0
protocol: MQTT
entrypoint: /opt/my-driver/main
runtime: oci://registry.example.com/iov/my-driver:1.0.0
ipcVersion: "1.0"
resources:
  cpu: "0.5"
  memory: 512Mi
network:
  allow:
    - 10.0.0.0/8:1883
deviceAccess:
  serial: []
  usb: []
compatibility:
  platform: ">=4.2.0"
  models: []
signature:
  alg: hmac-sha256
  value: <hex>
```

约束：`version` 必须为 semver；`runtime` 以 `oci://` 开头；CPU ≤ 4 核、内存 ≤ 4096 MiB；网络白名单不能是 `0.0.0.0/0` 或 `::/0`，CIDR 前缀不能小于 `/8`；平台版本需满足 `compatibility.platform`。

签名：对去掉 `signature` 后的 manifest 做 `json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=False)`，再用 `IOV_DRIVER_SIGNING_KEY` 计算 HMAC-SHA256 十六进制值。其他算法（如 cosign）没有内置验证器，返回 `DRV_UNSUPPORTED`，不会静默放行。

```bash
curl -X POST http://127.0.0.1:8081/v1/drivers \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  --data @manifest.json
```

接口：注册 `POST /v1/drivers`；列表/详情 `GET /v1/drivers`、`GET /v1/drivers/{id}`；灰度升级 `POST /v1/drivers/{id}/upgrade`（`{"version":"1.1.0","percent":10}`）；回滚 `POST /v1/drivers/{id}/rollback`。运行时：`POST/GET /v1/drivers/{id}/instances`；全局实例列表 `GET /v1/driver-instances`；`GET /v1/driver-instances/{id}`、`POST .../{id}/restart|stop|invoke`、`GET .../{id}/health`。命令回执明细：`GET /v1/commands/{id}/replies`。

**运行时**：`modules/driver/runtime.py` 与 `modules/sandbox/` 完成 OCI 拉取与 digest 校验、Docker/受限进程沙箱、Unix socket 版本化 IPC、健康采集、异常退出自动拉起与连续 5 次崩溃熔断（设备投影 `DEGRADED`）。本地 compose 默认使用 `process` 后端（`IOV_DRIVER_RUNTIME_BACKEND=process`），生产切换 `docker` 并挂载 `/var/run/docker.sock`；配置见 [iov.env.example](backend/deploy/iov.env.example)。真实厂商 SDK 镜像与外部 registry 需自行提供。

## 平台介绍

IOV-SDK 面向交通物联网、智慧病房、楼宇等场景，位于设备与业务系统之间：

- 南向：多协议、多厂商设备的插件化接入（设计目标）；
- 中间：统一物模型、字段/单位/状态码/告警等级映射、生命周期管理；
- 北向：REST/OpenAPI、MQTT、Webhook（当前仅 REST 完整实现）；
- 治理：设备档案、驱动版本、映射版本、配置版本、审计与可观测。

目标用户为平台运维、租户管理员、设备厂商/驱动开发者、集成商。控制台按角色显示菜单并做路由级权限校验。

设计目标为 GA 100 万设备、架构验证 1,000 万、1 亿仅容量推演；仓库内没有压测脚本、容量报告或多 Cell 部署，这些是设计目标而非已压测结果。

| 能力 | 状态 | 说明 |
| --- | --- | --- |
| 设备目录 CRUD、标签、版本、替换、导入/导出 | 已实现 | REST + 控制台 |
| 物模型版本/发布 | 已实现 | 版本不可变 |
| 映射创建/校验/执行 | 已实现 | AST 白名单、类型/枚举校验 |
| 驱动注册/升级/回滚/manifest 校验 | 已实现 | 治理面 + 运行时沙箱 |
| 指令创建/幂等/Outbox/超时/取消/回执接入 | 已实现 | 设备 mTLS 与网关 JWT 双通道；控制台提供回执独立详情与终态合并过程；Kafka `cmd_reply` 消费者未实现 |
| 事件/告警/订阅 | 部分实现 | 查询与订阅 CRUD 可用；原始报文消费默认关闭 |
| 数据查询/导出 | 已实现 | 热 ClickHouse + 冷 S3 Parquet；跨 Cell 为单客户端模拟 |
| JWT/AK-SK/RBAC/租户隔离/审计链 | 已实现 | 见 IAM 模块 |
| 连接寻址/路由/降级/Cell 接管 | 部分实现 | 单进程骨架，无真实多 Cell 演练 |
| 管理控制台 | 已实现 | JWT 粘贴登录，无 OIDC 登录页 |
| MQTT/HTTP/私有 TCP/SIP/GB28181/Modbus/OPC UA 网关 | 已实现 | `modules/gateway` + `/v1/gateways/*` 与控制台网关页（列表/详情/创建编辑/启停/点位查看）；`IOV_RUN_GATEWAYS` 默认关闭，`simulate=true` 可离线联调；SIP 仅信令面、OPC UA 仅 SecurityPolicy#None |
| 平台直收设备数据（HTTP/MQTT） | 已实现 | `modules/ingest` + `/v1/ingest/*`；HTTP 设备凭据直报、EMQX 鉴权/ACL 钩子与 MQTT 桥接写 `iov.raw`；平台不内置 Broker |
| 驱动 OCI 运行时、IPC、沙箱执行 | 已实现 | Docker/受限进程后端；本地 compose 用 process 后端；控制台驱动实例页支持启停/重启/调用/热配置与健康历史 |
| 边缘代理 | 部分实现 | 本地归一/单位/时序、阈值告警、断网补传与 `/v1/edges/*` API 及控制台边缘列表/详情已实现；打包、部署与 OTA 未实现 |
| 测试工具（协议模拟、驱动测试报告） | 部分实现 | 只有映射回放库 |
| Kubernetes/Helm/多地域/灾备 | 未实现 | 只有单机 Compose |
| 规则引擎、计费、视频媒体平面 | 不做 | 需求明确为非目标 |

## 服务器部署教程

本节为单台 Linux 服务器上的演示部署，不是生产高可用方案。

前置条件：Linux + Docker Engine + Docker Compose v2；放行 `8081`（API）与 `9002`（S3 预签名下载），不要对公网开放 `5432/6379/9092/8123/9000/9003`。仓库未给出单机容量基线，生产规格按 [05-详细设计](docs/05-详细设计.md) §6 测算。

```bash
git clone <repo-url> iov-sdk
cd iov-sdk
cp backend/deploy/iov.env.example backend/deploy/iov.env
```

至少修改：

```dotenv
IOV_REGION=cn-east-1
IOV_CELL_ID=cell-a
IOV_CELL_ENDPOINT=http://<服务器地址>:8081
IOV_JWT_HS256_SECRET=<强随机值>
IOV_AUDIT_HMAC_KEY=<强随机值>
IOV_CONFIG_SIGNING_KEY=<强随机值>
IOV_DRIVER_SIGNING_KEY=<强随机值>
IOV_S3_ACCESS_KEY=<强随机值>
IOV_S3_SECRET_KEY=<强随机值>
IOV_S3_PUBLIC_ENDPOINT=<服务器地址>:9002
```

`IOV_S3_PUBLIC_ENDPOINT` 必须与浏览器实际访问地址一致；接入企业 IdP 时把 `IOV_JWT_VERIFY_MODE` 改为 `jwks` 并配置 `IOV_JWT_JWKS_URL/ISSUER/AUDIENCE`。种子数据中的 Cell 端点 `http://backend:8080`、`http://backend-b:8080` 仅在 Compose 网络内有效。

```bash
docker compose up -d --build
docker compose ps
docker compose exec -T backend python /app/deploy/verify.py
```

控制台由 `frontend` 服务托管：多阶段构建产出静态资源，运行阶段使用 Nginx（[nginx.conf](frontend/deploy/nginx.conf)）提供 history 路由 fallback、静态资源缓存与 gzip，并把 `/v1`、`/healthz`、`/readyz`、`/metrics` 同源反代到 `backend:8080`。访问 `http://127.0.0.1:8088` 即可，无需单独起 dev server；生产必须启用 HTTPS。

```bash
docker compose logs -f backend
docker compose restart backend
docker compose stop
docker compose down            # 保留数据卷
docker compose down -v         # 连同数据卷删除
docker compose run --rm bootstrap
```

升级代码后通常执行 `docker compose up -d --build backend`。没有滚动升级、灰度发布或迁移版本表，迁移依赖 `IF NOT EXISTS` 幂等执行。

生产化缺口：无 Kubernetes/Helm、多节点调度、多 AZ/地域；无内置 TLS、WAF、审计外送；无备份/恢复、WAL 归档、对象存储生命周期；无镜像签名、SBOM、依赖漏洞扫描；无容量压测与故障演练。生产部署应以 04 第 4/6 章、05 第 6 章为基线补齐。

## 实战教程

以下命令假设后端运行在 `http://127.0.0.1:8081`。

```bash
# 1. 启动并确认就绪
cp backend/deploy/iov.env.example backend/deploy/iov.env
docker compose up -d --build
curl -s http://127.0.0.1:8081/readyz

# 2. 获取本地管理员 JWT（compose 启动时已由 console-token 自动签发）
TOKEN=$(cat backend/deploy/console.jwt)
# 需要重签时手动执行：
# TOKEN=$(docker compose exec -T backend python /app/deploy/mint_token.py \
#   --sub demo-admin \
#   --tenant-id 42f9192b-caad-568b-aae8-907381ff9729 \
#   --roles platform_admin \
#   | sed -n 's/^token=//p')

# 3. 查看连接寻址
curl -s "http://127.0.0.1:8081/v1/connection/address?protocol=mqtt5&deviceId=c9b41bee-c5ff-55ff-b353-3d07aaa29dac"

# 4. 查询设备目录
curl -s -H "Authorization: Bearer $TOKEN" \
  "http://127.0.0.1:8081/v1/devices?limit=5" | python3 -m json.tool

# 5. 下发指令
DEVICE_ID=90507f94-0276-56ea-8266-1f2b06661664   # dev-th-0001
COMMAND_ID=$(curl -s -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"service":"calibrate","params":{"offset":0.5},"timeoutMs":10000,"idempotencyKey":"demo-calibrate-1"}' \
  "http://127.0.0.1:8081/v1/devices/$DEVICE_ID/commands" | python3 -c 'import json,sys; print(json.load(sys.stdin)["commandId"])')

# 6. 上报回执（网关/运营侧；设备侧走 /v1/device-access/command-replies + mTLS）
curl -s -X POST \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"state":"succeeded","replyId":"demo-reply-1"}' \
  "http://127.0.0.1:8081/v1/devices/$DEVICE_ID/commands/$COMMAND_ID/replies" | python3 -m json.tool

# 7. 查询告警与审计
curl -s -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8081/v1/alarms?limit=5" | python3 -m json.tool
curl -s -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:8081/v1/audit-logs?limit=5" | python3 -m json.tool

# 8. 打开控制台（浏览器访问 http://127.0.0.1:8088）
# Compose 内置 frontend（Nginx + 同源反代），粘贴第 2 步 token
# 本地改前端代码时可改用 dev server（代理到 127.0.0.1:8081）
cd frontend && npm ci && npm run dev        # http://127.0.0.1:5173

# 9. 一键回归
cd ..
python3 tests/e2e/run_e2e.py \
  --base-url http://127.0.0.1:8081 \
  --jwt-secret iov-dev-jwt-hs256-secret-change-me-32bytes \
  --driver-signing-key iov-dev-driver-signing-key-change-me \
  --json-report /tmp/iov-e2e.json
```

第 3 步首次调用通常返回 `result=redirect`，带 `currentCell=cell-a` 重查后同 Cell 返回 `connect`；HTTP 返回 `httpStatus=307` 与 `X-Cell-Endpoint`，MQTT 5 返回 `mqttDisconnectCode=156`。E2E 默认 `--jwt-secret` 与示例配置不一致，使用示例配置时必须显式传入上述密钥；脚本会新增并软删除测试设备、追加审计记录，属于可重放操作。

## 开发教程

```text
backend/
  src/iov_sdk/
    api/           FastAPI 装配、路由、依赖、序列化、错误处理
    contracts/     Pydantic 北向契约（camelCase）
    kernel/        UUIDv7、时间、分页、semver、上下文、错误码
    infra/         PG/Redis/Redpanda/ClickHouse/S3 适配器与仓储
    modules/       目录、模型、映射、驱动、指令、事件、数据、IAM 等业务服务
    reliability/   路由、寻址、降级、Cell 接管、区域自治
    settings.py    环境变量配置与启动校验
  migrations/      PostgreSQL / ClickHouse DDL
  deploy/          初始化、验证、令牌签发脚本
frontend/
  Dockerfile       多阶段构建（node 构建 + nginx 运行）
  deploy/          nginx.conf（SPA fallback、缓存、同源反代）
  src/api/         北向 API 客户端
  src/stores/      会话与租户状态
  src/views/       页面
  src/i18n/        zh-CN / en-US
tests/e2e/         端到端脚本
docs/              需求、设计、评审、测试文档
```

后端开发：

```bash
cd backend
python3.11 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"
ruff check src deploy
mypy src
```

本机运行 `iov-api` 需把 `database_dsn/redis_url/kafka_brokers/clickhouse_url/s3_*` 指向可达地址并补齐密钥，否则拒绝启动。修改源码后执行 `docker compose up -d --build backend`；Compose 只挂载 `backend/deploy`，没有 `--reload` 开发容器。

前端开发：

```bash
cd frontend
npm ci
npm run dev        # 5173，Vite 代理 /v1 等到 127.0.0.1:8081
npm run typecheck
```

改完前端后执行 `docker compose up -d --build frontend` 重新构建并刷新 `http://127.0.0.1:8088`；Compose 中的 `frontend` 使用生产构建产物，不挂载源码，也没有热更新。

约定：只调用北向 API，不直连数据库或厂商 SDK；页面权限通过路由 `meta.perm` 与会话角色判断；文案同时维护 `zh-CN` 与 `en-US`；生产构建与 API 同源部署（后端没有 CORS 中间件，由 frontend Nginx 反代）。

接口与错误约定：业务路径统一 `/v1` 前缀，系统端点 `/healthz`、`/readyz`、`/metrics` 除外；JSON 用 camelCase，Python 内部用 snake_case；列表统一 `{ "items": [...], "nextCursor": "..." }`；错误统一 `{ "code": "...", "message": "...", "requestId": "...", "details": {...} }`；错误码只能使用 [errors.py](backend/src/iov_sdk/kernel/errors.py) 的 `ERROR_SPECS`；响应头 `X-Request-Id` 并透传 `traceparent`。

新增表或字段：在 `001_init.sql` 或 `002_clickhouse.sql` 追加 DDL，表与字段必须有注释；必要时同步 `seed.py`；执行 `docker compose run --rm bootstrap` 应用。仓库没有迁移版本表，复杂变更需自行设计兼容方案。

测试：端到端 `python3 tests/e2e/run_e2e.py`（需已启动后端）；没有单元测试、契约测试、前端组件测试或 CI。

约束：平台核心只用 Python，不引入 Java/JVM/Spring；依赖缺失时显式失败，不提供静默降级或假数据；设计文档是规范源，代码需与 04/05 的接口、错误码、数据语义一致。

## 开源许可

本项目采用 [Apache License 2.0](LICENSE) 许可，完整条款以根目录 [LICENSE](LICENSE) 文件为准。
