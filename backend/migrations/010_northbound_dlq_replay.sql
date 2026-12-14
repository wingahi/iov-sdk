-- IOV-SDK PostgreSQL 迁移 010：北向投递 DLQ 重放台账
-- 对应《05-详细设计》§1.9 event-service DLQ 治理与回放。
-- ClickHouse event_dlq 保存不可变死信事实；本表用唯一约束提供重放幂等声明，
-- 保证同一 DLQ 条目在并发/重复调用下最多成功重放一次。

CREATE TABLE IF NOT EXISTS event_dlq_replay (
  replay_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  dlq_id UUID NOT NULL,
  status TEXT NOT NULL DEFAULT 'REPLAYING'
    CHECK (status IN ('REPLAYING', 'SUCCEEDED', 'FAILED')),
  attempts INTEGER NOT NULL DEFAULT 1,
  subscription_id UUID,
  event_id UUID,
  detail TEXT NOT NULL DEFAULT '',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, dlq_id)
);

CREATE INDEX IF NOT EXISTS idx_event_dlq_replay_status
  ON event_dlq_replay (tenant_id, status, updated_at DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE event_dlq_replay IS '事件死信重放台账：以唯一约束保证同一 DLQ 条目最多成功重放一次';
COMMENT ON COLUMN event_dlq_replay.replay_id IS '重放记录唯一标识（UUIDv7）';
COMMENT ON COLUMN event_dlq_replay.tenant_id IS '所属租户';
COMMENT ON COLUMN event_dlq_replay.dlq_id IS '对应的 ClickHouse event_dlq.dlq_id';
COMMENT ON COLUMN event_dlq_replay.status IS '重放状态：REPLAYING 进行中 / SUCCEEDED 已成功 / FAILED 可重试失败';
COMMENT ON COLUMN event_dlq_replay.attempts IS '重放尝试次数；失败后允许显式重试并递增';
COMMENT ON COLUMN event_dlq_replay.subscription_id IS '重放目标订阅标识';
COMMENT ON COLUMN event_dlq_replay.event_id IS '被重放的标准事件标识';
COMMENT ON COLUMN event_dlq_replay.detail IS '最近一次重放失败详情或成功说明';
COMMENT ON COLUMN event_dlq_replay.created_at IS '首次声明重放时间';
COMMENT ON COLUMN event_dlq_replay.updated_at IS '最后更新时间';
