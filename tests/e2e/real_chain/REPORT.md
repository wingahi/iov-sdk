# 南北向真实链路联调结果报告

- 运行 ID：`20261216062538-0f75be`（宿主机产物目录 `artifacts/20261216142535-pre/`）
- 时间：2026-12-16T06:25:38Z ~ 2026-12-16T06:26:16Z（UTC）
- 环境：`docker compose` 全套（backend/EMQX/Redpanda/ClickHouse/SeaweedFS/postgres/redis）
- 后端：http://127.0.0.1:8081；gRPC：127.0.0.1:9091（容器内 9090）；
  EMQX：1883；Kafka：`redpanda:9092`；ClickHouse：`clickhouse:8123`；S3：`objectstore:9000`
- 结果：**13/13 通过（0 失败）**，串行执行，总耗时约 38s
- 产物：`report.json`、`report.md`、`baseline.json`、`backup/`（`postgres.sql`、
  `clickhouse-event.tsv`、`clickhouse-alarm.tsv`、`clickhouse-event_dlq.tsv`）

## 运行方式

```bash
python3 tests/e2e/real_chain/run.py
```

按需：`--skip-backup` 跳过 `pg_dump`/ClickHouse 全量备份，`--keep-container-artifacts`
保留容器内临时目录。手工分步执行见 `README.md`。

## 覆盖链路与结果

| 用例 | 真实组件链路 | 结果 | 关键证据 |
| --- | --- | --- | --- |
| RC-S-01 | 设备 → EMQX 鉴权/ACL 钩子 → MQTT 桥接 → Kafka `iov.raw` → normalizer → ClickHouse `iov.event`/`iov.alarm` → S3 `iov-raw` | PASS | 错误口令 CONNACK=`Not authorized`；设备 CONNACK=`Success`；`iov.raw` partition=1 offset=61；`iov-normalizer` 位点 61→62；CH event + alarm（critical）命中；对象 `raw/cell-a/.../a56d6cc3-....json` 内容与载荷一致；ACL 越权主题未进 Kafka |
| RC-S-02 | HTTP 直报 → Kafka → normalizer → CH/S3 | PASS | 202 accepted=1；raw offset=63；CH/对象命中；重复 eventId 时 Kafka 水位与 CH 行数不变 |
| RC-S-03 | 5 类南向网关（MQTT/HTTP/私有 TCP/Modbus/OPC UA）uplink → Kafka → normalizer → CH/S3；downlink 编码 | PASS | 5 条 raw、5 条 CH event、5 个 S3 对象全部命中；5 类下行均返回编码 |
| RC-S-04 | command API → outbox → Kafka `iov.cmd` → 设备 mTLS 回执 → PostgreSQL 终态 | PASS | `iov.cmd` offset=9，消息头 `commandId` 一致；accepted→running→succeeded 合并为 `SUCCEEDED`；迟到回执 `lateReply=true` 且不改终态 |
| RC-N-01 | 订阅 dispatch → 北向 MQTT Publisher → **真实 EMQX** → 独立订阅端 | PASS | 独立 MQTT 连接在 `iov/realchain/<runId>/telemetry` 收到 eventId 与 subscriptionId |
| RC-N-02 | 订阅 dispatch → **真实 HTTP 接收端** | PASS | 收到 POST；`X-IOV-Signature` 与 HMAC-SHA256 复算一致 |
| RC-N-03 | 投递失败重试 → ClickHouse `iov.event_dlq` → replay API → HTTP 重投 | PASS | DLQ `subscription_delivery_failed`；重放后 `REPLAYED`；二次重放 `duplicate=true` 且无重复投递 |
| RC-N-04 | 反向 Webhook 入站签名/nonce/幂等 → PostgreSQL | PASS | 201 受理、重复投递幂等、错误签名 401、投递详情落库 |
| RC-N-05 | gRPC 9090 JWT/AK-SK 鉴权 + `StreamEvents` | PASS | Ping 通过；流式收到 ready 帧与真实事件帧；非法 JWT 被拒 |
| RC-N-06 | SSE `/v1/streams/sse` | PASS | ready 帧 + 真实事件帧（eventId/载荷一致） |
| RC-N-07 | WebSocket `/v1/streams/ws` | PASS | subscribed 帧 + 真实事件帧 |
| RC-N-08 | AK/SK 签名（HTTP + gRPC metadata） | PASS | 签名通过；nonce 重放 401；错误签名 401；吊销后 HTTP/gRPC 均 401 |
| RC-X-01 | 套件级恢复校验 | PASS | PG 行数与基线一致；Kafka 水位单调；消费开关恢复为初始 `enabled=false` |

### 失败环节定位能力

每条用例结果包含 `stage` 字段，可直接定位到：`EMQX_AUTH` / `EMQX_ACL` / `KAFKA_RAW` /
`KAFKA_OFFSET` / `KAFKA_CMD` / `KAFKA_CONSUMER_OFFSET` / `NORMALIZER` /
`CLICKHOUSE(_ALARM)` / `OBJECT_STORE` / `HTTP_INGEST` / `GATEWAY_<PROTO>` /
`COMMAND_REPLY` / `DLQ(_REPLAY)` / `NORTHBOUND_MQTT/WEBHOOK` / `INBOUND` /
`GRPC(_AUTH/STREAM)` / `SSE` / `WEBSOCKET` / `AKSK_*` / `RESTORE`。
存在失败时执行器自动收集各服务本次运行时间段日志到 `artifacts/<runId>/logs/`。

## 环境恢复校验

```json
{
  "pgDiffs": {},
  "chCounts": {"baseline": {"event": 193, "alarm": 24, "event_dlq": 63},
                "final":    {"event": 193, "alarm": 24, "event_dlq": 63}},
  "kafkaWatermarksMonotonic": true,
  "normalizerOffsets": {"baseline": {"iov.raw:0": 0, "iov.raw:1": 61, "iov.raw:2": 77},
                         "final":    {"iov.raw:0": 0, "iov.raw:1": 75, "iov.raw:2": 77}},
  "s3ObjectCount": {"baseline": 72, "final": 72},
  "consumer": {"initialEnabled": false, "finalEnabled": false},
  "consumerRestored": true
}
```

- 测试前已 `pg_dump` 全库与 ClickHouse 三表全量备份；未删除任何既有业务数据。
- Kafka 只追加，无法回滚：以水位单调递增 + `iov-normalizer` 位点推进记录恢复结果。
- 运行前消费开关为关闭且有存量 backlog（`verify.py` 等工具写入），套件先开启消费并
  排空后再取基线；排空产生的 CH 行属真实消费结果，未删除。
- 复跑 `docker compose exec -T backend python /app/deploy/verify.py`：**367/367 通过**。
- `tests/e2e/run_e2e.py` 未在本任务重跑；其已知 `RT-13` 时间漂移失败与本套件无关。

## 发现的产品问题（先报不改）

| # | 级别 | 现象与证据 | 影响/建议 |
| --- | --- | --- | --- |
| 1 | 中 | **gRPC 非法 JWT 返回 `StatusCode.UNKNOWN`，并把内部 `jwt.exceptions.DecodeError` 文本带出**（RC-N-05 备注） | 与 HTTP 畸形 JWT 返回 500 的问题同源；实时通道鉴权失败应是 `UNAUTHENTICATED`，且不应泄露内部异常文本 |
| 2 | 中 | **网关 downlink 只做编码、不发送**：MQTT/HTTP/TCP/Modbus/OPC UA 五类均 `sent=false`（RC-S-03） | 南向网关下行没有真正到达 broker/设备，只有指令域的 `iov.cmd` 是真实投递；网关下行链路存在能力缺口 |
| 3 | 中 | **映射要求所有源字段齐全**：`sensor.mapping` 需要 `$temperature`/`$humidity`/`$mode` 同时存在；网关只上报部分点位时整条遥测记为 `MAP_RULE_MISSING` 进 DLQ，不产生 CH 事件（首轮试跑实测） | “部分点位上送”会被整条丢弃，设备厂商按需上报时容易丢数；建议确认是否允许缺省字段或按规则局部容错 |
| 4 | 中 | **签发设备证书会把 `device_identity.auth_type` 从 `SECRET` 改为 `CERT`**（证书模块 `set_identity_cert`） | 存量 SECRET 设备补签证书后将无法再用 MQTT/HTTP 的 secret 接入，两种身份互斥；本次为避免污染种子设备改用临时设备 |
| 5 | 低 | **MQTT ACL 越权发布被静默丢弃**：报文未进 Kafka，但 QoS1 发布端仍收到 PUBACK，设备侧无可见错误（RC-S-01） | MQTT 语义允许，但设备无法感知 ACL 拒绝；如需可观测建议 EMQX `deny_action` 或平台侧提示 |
| 6 | 低 | 默认 `IOV_RUN_CONSUMERS=false` 但 `iov.raw` 会累积 backlog（本次启动时 6 条） | 默认部署下南向数据不会自动入库；需明确运营开关约定或启动即排空策略 |

## 复跑与产物

```bash
# 完整复跑（含备份）
python3 tests/e2e/real_chain/run.py

# 仅跑用例（不重复 pg_dump/CH 全量备份）
python3 tests/e2e/real_chain/run.py --skip-backup
```

- 用例实现：`tests/e2e/real_chain/run_real_chain.py`
- 使用说明：`tests/e2e/real_chain/README.md`
- 结果与基线：`tests/e2e/real_chain/artifacts/20261216142535-pre/`
- 本次仅新增 `tests/e2e/real_chain/` 与 `.gitignore` 的 artifacts 忽略项；
  未修改业务代码、未重启服务、未提交。
