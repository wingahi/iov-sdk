# 控制台真实浏览器 E2E

基于 Playwright 驱动 Chromium/Chrome，对 `frontend` 控制台做端到端验收；与
`tests/e2e/run_e2e.py`（接口级 E2E）互补，不修改、不复用其业务代码。

## 运行

```bash
# 1. 依赖（仓库根目录执行；tests/.venv 已被 .gitignore 忽略）
python3 -m venv tests/.venv
tests/.venv/bin/pip install -r tests/e2e/browser/requirements.txt

# 2. 浏览器：优先 Playwright 自带 Chromium；网络受限时可跳过，脚本会自动回退系统 Chrome
tests/.venv/bin/python -m playwright install chromium

# 3. 前置：docker compose up -d 已完成，console 8088 / backend 8081 可访问
tests/.venv/bin/python tests/e2e/browser/run_console_e2e.py \
  --json-report /tmp/iov-console-e2e.json \
  --markdown-report /tmp/iov-console-e2e.md
```

常用参数：

| 参数 | 说明 |
| --- | --- |
| `--console-url` / `--backend-url` | 控制台 / 后端地址，默认 `http://127.0.0.1:8088`、`http://127.0.0.1:8081` |
| `--token-file` / `--token` | 控制台 JWT，默认读取 `backend/deploy/console.jwt` |
| `--env-file` | 读取 `IOV_DRIVER_SIGNING_KEY`，默认 `backend/deploy/iov.env` |
| `--only LOGIN-01,CAT-01` | 仅跑指定用例（仍会串行执行并做恢复校验） |
| `--headed --slow-mo 200` | 可视化调试 |
| `--channel chrome` | 强制使用系统 Chrome；留空时先试 Playwright Chromium，缺失自动回退 Chrome |
| `--artifacts-dir` | 产物根目录，默认 `tests/e2e/browser/artifacts/<runId>` |
| `--skip-backup` | 跳过 `pg_dump` / ClickHouse 告警备份（基线快照仍会生成） |

退出码：全部通过 `0`，存在失败 `1`。失败用例会在
`artifacts/<runId>/cases/<caseId>/` 下生成 `failure.png` 与 `console.json`
（console error、pageerror、失败 `/v1` 请求、清理异常）。

## 数据隔离与恢复

- 运行前：通过 API 对所有受影响集合（厂商、设备型号、物模型、映射、驱动、设备、
  订阅、配置、租户、导出任务）做 ID 基线快照，并 `pg_dump` 全库、导出 ClickHouse
  `iov.alarm`，统一落在 `artifacts/<runId>/backup/`。
- 运行中：所有写操作只使用 `browser-e2e-<runId>` 前缀的测试数据；需要设备/厂商等
  夹具时走已有 HTTP API，不手工改库。
- 每条用例结束：LIFO 执行清理（REST 删除优先；无删除接口的实体按精确 ID 走 SQL，
  仅删除本次创建的行），随后与基线 ID 集合比对，并扫描全集合是否残留前缀数据。
- 结束后：不删除任何既有业务数据。设备类测试使用软删除后按 ID 硬清理，使列表
  恢复基线；告警类测试只操作本次注入的告警编码并按编码删除 ClickHouse 行。

> 清理与备份需要本机可执行 `docker compose exec`（postgres / clickhouse）。
> 不重启任何服务；告警用例若临时开启数据消费开关，会在清理阶段恢复原状态。

## 目录

```
tests/e2e/browser/
  run_console_e2e.py     # 串行用例执行器 + Playwright 封装 + 清理/校验
  requirements.txt
  artifacts/<runId>/
    backup/              # baseline.json、postgres.sql、clickhouse-alarm.tsv
    cases/<caseId>/      # 仅失败用例：failure.png、console.json
```

## 覆盖说明

截至本轮，控制台已补齐「网关 / 边缘 / 驱动实例」页面与菜单，浏览器 E2E 通过
`GW-01`、`EDGE-01`、`DRVINST-01` 覆盖列表、详情与主要操作；命令回执独立详情由
`RUN-04` 覆盖。`SWEEP-01` 会巡检全部路由页面，环境基线包含 13 类集合
（新增 `gateways`、`edges`、`driver_instances`）。接口层仍由
`docker compose exec -T backend python /app/deploy/verify.py` 与
`tests/e2e/run_e2e.py` 兜底。
