# 南北向真实链路联调（real_chain）

对 iov-sdk 的南北向数据链路做**真实组件**联调：所有经过 EMQX / Kafka(Redpanda) /
ClickHouse / 对象存储(SeaweedFS S3) 的数据流转都走真实服务，不使用 mock 或桩。
接口级验收仍由 `tests/e2e/run_e2e.py` 与 `backend/deploy/verify.py` 覆盖，本套件补充
“报文真的进 Broker / Topic / 库 / 对象 / 实时通道”的证据链。

## 运行

```bash
# 前置：docker compose up -d 已完成（backend/emqx/redpanda/clickhouse/objectstore/postgres/redis 运行中）
python3 tests/e2e/real_chain/run.py

# 跳过 pg_dump / ClickHouse 备份（基线快照仍会生成）
python3 tests/e2e/real_chain/run.py --skip-backup
```

执行器会把 `run_real_chain.py` 复制到 backend 容器内运行（容器内已安装
paho / aiokafka / boto3 / grpcio / websockets / asyncpg），因此用例可以直连
`emqx:1883`、`redpanda:9092`、`clickhouse:8123`、`objectstore:9000`、`backend:8080`
与 gRPC `127.0.0.1:9090`，并且 Webhook 目标使用 `http://backend:<port>` 走真实 HTTP。

手工分步（调试用）：

```bash
docker compose cp tests/e2e/real_chain/run_real_chain.py backend:/tmp/run_real_chain.py
docker compose exec -T backend python /tmp/run_real_chain.py --artifacts-dir /tmp/iov-real-chain/dev
docker compose cp backend:/tmp/iov-real-chain/dev /tmp/iov-real-chain-dev
```

退出码：全部通过 `0`，存在失败 `1`，前置检查失败 `2`。

## 用例与真实组件

| 用例 | 覆盖链路 | 关键校验点 |
| --- | --- | --- |
| RC-S-01 | 设备 → EMQX(HTTP 鉴权/ACL 钩子) → MQTT 桥接 → Kafka `iov.raw` → normalizer → ClickHouse `iov.event`/`iov.alarm` → S3 `iov-raw` | 错误口令 CONNACK 拒绝；正确设备 CONNACK=Success；`iov.raw` 位点推进且含 eventId；越权主题不进 Kafka；CH 行/告警行命中；对象键与载荷一致；`iov-normalizer` 消费位点推进 |
| RC-S-02 | HTTP 直报 → Kafka → normalizer → CH/S3 | 202 accepted；raw 位点推进；CH/对象命中；重复 eventId 时 Kafka 水位与 CH 行数不变 |
| RC-S-03 | 网关 uplink（MQTT/HTTP/私有 TCP/Modbus/OPC UA）→ Kafka → normalizer → CH/S3；下行编码 | 五类协议均解码成功；raw 命中 5 条；CH/S3 命中 5 条；下行编码返回（记录 `sent=false` 缺口） |
| RC-S-04 | command API → Kafka `iov.cmd`（outbox 投递）→ 设备 mTLS 回执 → PostgreSQL 终态 | `iov.cmd` 消息头含 commandId；accepted/running/succeeded 合并为 SUCCEEDED；迟到回执不改终态 |
| RC-N-01 | normalizer → 订阅 dispatch → 北向 MQTT Publisher → **真实 EMQX** → 独立 MQTT 订阅端 | 订阅端真实收到 topic/eventId/subscriptionId/载荷 |
| RC-N-02 | 订阅 dispatch → **真实 HTTP 接收端** | 收到 POST；`X-IOV-Signature` 与 HMAC-SHA256 复算一致 |
| RC-N-03 | 投递失败重试 → ClickHouse `iov.event_dlq` → DLQ replay API → HTTP 重投 | DLQ 行 reason/eventId/targetType；REPLAYED；二次重放幂等且无重复投递 |
| RC-N-04 | 反向 Webhook 入站（签名/nonce/幂等）→ PostgreSQL | 201 受理；重复投递幂等；错误签名 401；投递详情落库 |
| RC-N-05 | gRPC 9090：JWT/AK-SK 鉴权 + `StreamEvents` | Ping 通过；非法 JWT 被拒；流式收到 ready + 真实事件 |
| RC-N-06 | SSE `/v1/streams/sse` | ready 帧 + 真实事件帧（eventId/载荷） |
| RC-N-07 | WebSocket `/v1/streams/ws` | subscribed 帧 + 真实事件帧 |
| RC-N-08 | AK/SK 签名（HTTP + gRPC metadata） | 签名通过；nonce 重放 401；错误签名 401；吊销后 HTTP/gRPC 均拒绝 |
| RC-X-01 | 套件级恢复校验 | PostgreSQL 行数回到基线；ClickHouse 行数回到基线；Kafka 水位单调；消费开关复原 |

## 数据备份与恢复

运行前（宿主机执行器）：

- `pg_dump` 全库 → `artifacts/<runId>/backup/postgres.sql`
- ClickHouse `iov.event` / `iov.alarm` / `iov.event_dlq` 全量 TSV → `backup/clickhouse-*.tsv`
- 套件内写入 `baseline.json`：PG 行数、CH 计数、Kafka 水位、normalizer 消费位点、
  S3 对象数、消费开关初始状态

运行中：

- 用例串行；每条用例开始前记录 PG 行数、该设备当日 S3 对象集合为“用例基线”。
- 测试数据统一带 `realchain-<runId>` 前缀或使用种子设备 `dev-th-0003`。
- 用例结束按 LIFO 清理：REST/API 删除（订阅、网关、入站回调、凭证）；
  临时设备/指令/证书按精确 ID 走 SQL 删除；CH 行按 eventId/alarmId/dlqId +
  “用例时间窗 + 测试设备”双重条件删除；S3 对象按 rawRef + 设备前缀新增集合删除。
- 随后校验：用例窗口内该设备在 CH/S3 无残留、PG 行数与用例基线一致；
  不一致则判该用例失败（stage=`RESTORE`）。

Kafka 为只追加介质，无法回滚：以“水位单调递增 + `iov-normalizer` 消费位点推进”
作为恢复校验，并在报告中记录前后位点。审计日志为追加型业务数据，不删除。

> 说明：`verify.py` 等既有工具会在消费开关关闭时向 `iov.raw` 写入报文，形成存量
> backlog。套件启动时会先开启消费并排空 backlog，再以排空后的快照作为基线；这些
> 由 backlog 消费产生的 CH 行属于真实消费结果，不删除。

## 失败定位

每条用例的结果包含 `stage` 与 `checks`，stage 直接指向环节：

`PREFLIGHT` / `CONSUMER` / `EMQX_AUTH` / `EMQX_ACL` / `KAFKA_RAW` / `KAFKA_OFFSET` /
`KAFKA_CMD` / `KAFKA_CONSUMER_OFFSET` / `NORMALIZER` / `CLICKHOUSE` /
`CLICKHOUSE_ALARM` / `OBJECT_STORE` / `HTTP_INGEST` / `GATEWAY_<PROTO>` /
`COMMAND_REPLY` / `DLQ` / `DLQ_REPLAY` / `NORTHBOUND_MQTT` / `NORTHBOUND_WEBHOOK` /
`INBOUND` / `GRPC` / `GRPC_AUTH` / `GRPC_STREAM` / `SSE` / `WEBSOCKET` /
`AKSK_*` / `RESTORE`。

存在失败时执行器会自动抓取 `backend/emqx/redpanda/clickhouse/objectstore/postgres/redis`
在本次运行时间段的日志到 `artifacts/<runId>/logs/`。

## 产物

```
tests/e2e/real_chain/
  run.py                 # 宿主机执行器（前置检查、备份、容器内执行、产物/日志回收）
  run_real_chain.py      # 用例实现（在 backend 容器内运行）
  artifacts/<runId>/     # 已 gitignore
    baseline.json
    report.json / report.md
    backup/              # postgres.sql、clickhouse-*.tsv
    logs/                # 仅失败时收集
```
