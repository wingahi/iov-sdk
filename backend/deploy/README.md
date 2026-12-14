# IOV-SDK 本地部署说明

## 启动与验证

首次启动前基于示例生成本地配置（`iov.env` 不入库）：`cp backend/deploy/iov.env.example backend/deploy/iov.env`。

```bash
# 构建并启动全部依赖（PostgreSQL 15 / Redis / Redpanda / ClickHouse / SeaweedFS S3）
docker compose up -d --build

# 首次启动由 bootstrap 一次性服务完成建表、Topic/Bucket 创建与模拟数据写入
docker compose run --rm bootstrap        # 需要重置/补齐种子数据时重跑

# 联调验证（健康检查、接口、分页、CH/Kafka/S3、审计链、JWT 双模式验签）
docker compose exec -T backend python /app/deploy/verify.py
```

访问地址：API `http://127.0.0.1:8081`（宿主 8080 被占用时使用 8081）；对象存储 S3 `http://127.0.0.1:9002`。

## 控制台 JWT 自动签发（仅本地开发）

`docker compose up -d` 会运行一次性服务 `console-token`：等待 `backend` 健康后，用后端镜像执行 `python /app/deploy/mint_token.py`，为 `demo-admin`（种子演示租户 `42f9192b-caad-568b-aae8-907381ff9729`、角色 `platform_admin`）签发 HS256 JWT，默认 24 小时有效。服务只签发、不自动登录，控制台仍需手动粘贴 token。

```bash
# 日志中 token= 单独一行，可直接截取
docker compose logs --no-color console-token | sed -n 's/^.*token=//p' | head -1
# 同时落盘到宿主机（已 gitignore）
cat backend/deploy/console.jwt
```

| 变量 | 默认值 | 说明 |
|---|---|---|
| `IOV_CONSOLE_TOKEN_ENABLED` | `true` | `false` 时不签发，仅打印提示并以退出码 0 结束 |
| `IOV_CONSOLE_TOKEN_SUB` | `demo-admin` | token subject |
| `IOV_CONSOLE_TOKEN_TENANT_ID` | `42f9192b-caad-568b-aae8-907381ff9729` | 租户 ID |
| `IOV_CONSOLE_TOKEN_ROLES` | `platform_admin` | 角色，逗号分隔 |
| `IOV_CONSOLE_TOKEN_EXPIRES_HOURS` | `24` | 有效期（小时） |

关闭方式：`IOV_CONSOLE_TOKEN_ENABLED=false docker compose up -d`，或写入项目根 `.env` 后重新 `up -d`。

> 安全提示：token 持有 `platform_admin` 权限，使用演示密钥签发，仅供本地开发便利；生产部署必须关闭，并接入企业 IdP。

## JWT 验签配置

验签支持两种模式，通过 `IOV_JWT_VERIFY_MODE` 切换，默认 `auto` 保持既有链路：

| 模式 | 行为 |
|---|---|
| `auto` | 按 token 的 `alg` 选择：HS256 用共享密钥；非对称优先本地 PEM；否则走 JWKS |
| `hs256` | 仅接受 HS256，使用 `IOV_JWT_HS256_SECRET`；拒绝非对称 token |
| `jwks` | 仅接受非对称算法，按 `kid` 从 `IOV_JWT_JWKS_URL` 拉取公钥集；拒绝 HS256（防算法混淆） |

相关配置（见 `backend/deploy/iov.env`）：

| 变量 | 说明 |
|---|---|
| `IOV_JWT_VERIFY_MODE` | `auto` / `hs256` / `jwks` |
| `IOV_JWT_ALLOWED_ALGORITHMS` | 允许的算法白名单，逗号分隔，默认 `HS256,RS256,ES256` |
| `IOV_JWT_ISSUER` / `IOV_JWT_AUDIENCE` | 配置后强制校验 `iss` / `aud` |
| `IOV_JWT_JWKS_URL` | JWKS 地址（`jwks` 模式必填） |
| `IOV_JWKS_TTL_S` | JWKS 本地缓存有效期，默认 300s |
| `IOV_JWKS_FAILURE_POLICY` | 取不到 key 时策略：`fail_closed`（默认拒绝）/ `use_stale`（陈旧窗口内复用缓存） |
| `IOV_JWKS_STALE_TTL_S` | `use_stale` 允许复用过期缓存的最长时间，默认 3600s |
| `IOV_JWKS_TIMEOUT_S` | JWKS 拉取超时，默认 5s |
| `IOV_JWT_PUBLIC_KEY_PEM` | 可选，静态公钥（`auto` 模式优先于 JWKS） |

### 模式示例

HS256（当前本地默认）：

```dotenv
IOV_JWT_VERIFY_MODE=hs256
IOV_JWT_HS256_SECRET=<shared-secret>
```

JWKS：

```dotenv
IOV_JWT_VERIFY_MODE=jwks
IOV_JWT_JWKS_URL=https://idp.example.com/.well-known/jwks.json
IOV_JWT_ALLOWED_ALGORITHMS=RS256,ES256
IOV_JWT_ISSUER=https://idp.example.com/
IOV_JWT_AUDIENCE=iov-console
IOV_JWKS_FAILURE_POLICY=use_stale
```

修改后重启后端：`docker compose up -d --no-deps backend`。CRL 时间戳由 `crl-sync` 服务持续刷新；CRL 陈旧超过 `IOV_CRL_MAX_AGE_S` 时新会话按 fail-closed 拒绝。

## 对象存储

对象存储使用 SeaweedFS S3 Gateway（非 MinIO）。`IOV_S3_ENDPOINT` 为容器内地址，`IOV_S3_PUBLIC_ENDPOINT` 为浏览器可访问的预签名地址（签名绑定 Host，跨机器访问时需改为对外域名）。

## 说明

- 当前镜像为本地开发用，`backend/deploy/iov.env` 中的密钥均为演示值，生产必须替换并接入 KMS/Vault。
- 导出下载链接有效期由 `ObjectStore.presigned_url(expires_s)` 控制，默认 3600s。
