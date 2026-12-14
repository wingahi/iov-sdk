-- IOV-SDK ClickHouse 迁移 011：北向投递 DLQ 字段补齐
-- 对应《05-详细设计》§1.9 event-service DLQ 治理与回放。
-- 010 号 PostgreSQL 迁移保存重放声明台账；本迁移让死信事实本身携带
-- 订阅/事件引用、重试上限、重放状态与重放时间，便于查询与审计。
-- 使用 ADD COLUMN IF NOT EXISTS 保证在已有 002 建表的环境上可重复执行。

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS subscription_id Nullable(UUID) COMMENT '投递失败关联的订阅 ID（解析类死信为空）';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS event_id Nullable(UUID) COMMENT '投递失败关联的标准事件 ID（解析类死信为空）';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS target_type LowCardinality(String) DEFAULT '' COMMENT '失败目标类型：mqtt/webhook；解析类死信为空';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS max_retry UInt32 DEFAULT 0 COMMENT '本次投递允许的最大重试次数（0 表示不重试）';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS status LowCardinality(String) DEFAULT 'PENDING' COMMENT '重放状态：PENDING 待重放 / REPLAYING 进行中 / REPLAYED 已重放';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS replay_count UInt32 DEFAULT 0 COMMENT '成功重放次数（幂等台账保证最多 1 次）';

ALTER TABLE iov.event_dlq
  ADD COLUMN IF NOT EXISTS replayed_at Nullable(DateTime64(3, 'UTC')) COMMENT '最近一次成功重放时间';
