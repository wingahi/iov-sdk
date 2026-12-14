-- IOV-SDK PostgreSQL 迁移 006：设备回执接入
-- 对应《05-详细设计》§1.7 指令状态机、§2.2 指令下发与回执。
-- 回执以 commandId 或租户内唯一幂等键关联指令；终端回执写入明细，
-- 迟到/重复回执不改写指令终态，只记录到本表并回填 command.late_reply。

CREATE TABLE IF NOT EXISTS command_reply (
  reply_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  command_id UUID NOT NULL,
  device_id UUID NOT NULL,
  reply_key TEXT NOT NULL,
  idempotency_key TEXT,
  reply_state TEXT NOT NULL CHECK (reply_state IN
    ('accepted','running','succeeded','failed','timeout','rejected','expired','canceled')),
  applied_state TEXT NOT NULL CHECK (applied_state IN
    ('CREATED','QUEUED','SENT','ACKED','RUNNING','SUCCEEDED','REJECTED','FAILED','EXPIRED','TIMEOUT','CANCELED')),
  error JSONB,
  device_ts TIMESTAMPTZ,
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  late_reply BOOLEAN NOT NULL DEFAULT FALSE,
  UNIQUE (tenant_id, command_id, reply_key)
);

CREATE INDEX IF NOT EXISTS idx_command_reply_command
  ON command_reply (command_id, received_at DESC);
CREATE INDEX IF NOT EXISTS idx_command_reply_device
  ON command_reply (tenant_id, device_id, received_at DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE command_reply IS '设备/网关回执明细：按 commandId 或幂等键关联指令，作为去重与迟到回执对账依据';
COMMENT ON COLUMN command_reply.reply_id IS '回执记录唯一标识（UUIDv7）';
COMMENT ON COLUMN command_reply.tenant_id IS '所属租户';
COMMENT ON COLUMN command_reply.command_id IS '关联指令（command.command_id）';
COMMENT ON COLUMN command_reply.device_id IS '上报回执的设备';
COMMENT ON COLUMN command_reply.reply_key IS '回执去重键：设备 replyId 或状态/时间/错误的指纹';
COMMENT ON COLUMN command_reply.idempotency_key IS '下发指令时使用的幂等键（可空）';
COMMENT ON COLUMN command_reply.reply_state IS '设备回执状态原文：accepted/running/succeeded/failed/timeout/rejected/expired/canceled';
COMMENT ON COLUMN command_reply.applied_state IS '回执合并后指令实际状态（迟到回执为原终态）';
COMMENT ON COLUMN command_reply.error IS '设备回执错误详情（JSON）';
COMMENT ON COLUMN command_reply.device_ts IS '设备侧回执时间（可空）';
COMMENT ON COLUMN command_reply.received_at IS '平台接收时间';
COMMENT ON COLUMN command_reply.late_reply IS '是否为终态后到达的迟到回执';
