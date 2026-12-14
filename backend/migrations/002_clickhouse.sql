-- IOV-SDK ClickHouse DDL（对应《05-详细设计》§3.3）
-- 入口：clickhouse-client --multiquery < migrations/002_clickhouse.sql
-- 注释规范：新增表/字段必须在同一变更脚本内补充表级与列级注释；
-- ClickHouse 不支持 COMMENT ON 语法，使用等价的 CREATE TABLE ... COMMENT 与列 COMMENT。

CREATE DATABASE IF NOT EXISTS iov;

CREATE TABLE IF NOT EXISTS iov.event (
  event_id UUID COMMENT '标准事件唯一标识（UUIDv7，去重令牌）',
  tenant_id UUID COMMENT '所属租户',
  device_id UUID COMMENT '设备唯一标识',
  device_key String COMMENT '设备业务键（冗余便于检索）',
  event_type LowCardinality(String) COMMENT '事件类型：telemetry/alarm/status 等',
  event_key LowCardinality(String) COMMENT '事件业务键（模型中定义）',
  level LowCardinality(String) COMMENT '事件级别：info/warning/minor/major/critical',
  device_ts DateTime64(3, 'UTC') COMMENT '设备侧事件时间',
  server_ts DateTime64(3, 'UTC') COMMENT '平台接收时间（用于分区与排序）',
  model_id String COMMENT '物模型标识',
  model_version LowCardinality(String) COMMENT '物模型版本（semver）',
  mapping_version LowCardinality(String) COMMENT '映射版本（semver）',
  schema_version LowCardinality(String) COMMENT 'schema 版本（semver）',
  raw_code String COMMENT '原始报文中的告警/事件编码',
  payload String COMMENT '标准事件载荷（JSON 字符串）',
  raw_ref String COMMENT '原始报文在对象存储中的引用',
  replay_of Nullable(UUID) COMMENT '回放来源事件 ID（原始事件为空）',
  ingest_version UInt64 COMMENT '写入版本号（ReplacingMergeTree 版本列）',
  is_current UInt8 DEFAULT 1 COMMENT '是否当前有效版本：1 有效，0 已被回放替代'
) ENGINE = ReplacingMergeTree(ingest_version)
PARTITION BY toYYYYMM(server_ts)
ORDER BY (tenant_id, device_id, server_ts, event_id)
TTL toDateTime(server_ts) + INTERVAL 120 DAY
-- 打开非复制表的插入去重窗口，使 insert_deduplication_token=eventId 生效：
-- 同一原始报文重复投递（至少一次消费）不会产生第二行标准事件。
SETTINGS index_granularity = 8192, non_replicated_deduplication_window = 1000
COMMENT '标准事件表：归一后的遥测/事件主存储，按租户与设备排序';

CREATE TABLE IF NOT EXISTS iov.alarm (
  alarm_id UUID COMMENT '告警实例唯一标识',
  tenant_id UUID COMMENT '所属租户',
  device_id UUID COMMENT '告警设备',
  code String COMMENT '告警编码（事件 key）',
  level LowCardinality(String) COMMENT '告警级别',
  state LowCardinality(String) COMMENT '告警状态：ACTIVE/ACKED/SUPPRESSED/CLEARED',
  first_seen DateTime64(3, 'UTC') COMMENT '首次发生时间',
  last_seen DateTime64(3, 'UTC') COMMENT '最近发生时间',
  count UInt64 COMMENT '去重窗口内发生次数',
  cleared_at Nullable(DateTime64(3, 'UTC')) COMMENT '恢复时间（未恢复为空）',
  dedupe_key String COMMENT '去重键（租户+设备+编码）',
  suppressed_by String COMMENT '抑制来源（策略/人工）',
  suppressed_until Nullable(DateTime64(3, 'UTC')) COMMENT '抑制截止时间',
  ingest_version UInt64 COMMENT '写入版本号（ReplacingMergeTree 版本列）'
) ENGINE = ReplacingMergeTree(ingest_version)
PARTITION BY toYYYYMM(first_seen)
ORDER BY (tenant_id, device_id, code, first_seen)
TTL toDateTime(first_seen) + INTERVAL 90 DAY
SETTINGS index_granularity = 8192
COMMENT '告警表：按去重键合并的告警生命周期状态';

CREATE TABLE IF NOT EXISTS iov.event_dlq (
  dlq_id UUID COMMENT '死信记录唯一标识',
  tenant_id UUID COMMENT '所属租户',
  device_id UUID COMMENT '关联设备（未知时为空 UUID）',
  raw_ref String COMMENT '原始报文引用',
  reason LowCardinality(String) COMMENT '死信原因（错误码）',
  detail String COMMENT '错误详情',
  retry_count UInt32 COMMENT '已重试次数',
  ts DateTime64(3, 'UTC') COMMENT '进入死信时间'
) ENGINE = MergeTree
PARTITION BY toYYYYMM(ts)
ORDER BY (tenant_id, device_id, ts)
TTL toDateTime(ts) + INTERVAL 30 DAY
COMMENT '事件死信表：解析/映射/校验失败的可重放原始记录';
