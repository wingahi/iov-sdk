-- IOV-SDK PostgreSQL 迁移 012：业务系统反向推送 Webhook（北向入站）
-- 对应《05-详细设计》§1.11 northbound-gateway。
-- 业务系统在平台注册回调配置（含 HMAC 密钥），平台据此校验入站报文；
-- 投递结果按 (tenant_id, webhook_id, idempotency_key) 唯一约束持久化，
-- 配合 Redis nonce 短窗口，实现“至少一次投递 + 幂等接收”。

CREATE TABLE IF NOT EXISTS inbound_webhook (
  webhook_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  name TEXT NOT NULL,
  description TEXT NOT NULL DEFAULT '',
  secret_cipher TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'ACTIVE'
    CHECK (status IN ('ACTIVE', 'DISABLED')),
  clock_skew_s INTEGER NOT NULL DEFAULT 300
    CHECK (clock_skew_s BETWEEN 1 AND 3600),
  last_received_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, name)
);

CREATE TABLE IF NOT EXISTS inbound_webhook_delivery (
  delivery_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  webhook_id UUID NOT NULL,
  idempotency_key TEXT NOT NULL,
  request_digest TEXT NOT NULL,
  event_type TEXT NOT NULL,
  payload JSONB NOT NULL DEFAULT '{}'::jsonb,
  result JSONB NOT NULL DEFAULT '{}'::jsonb,
  status TEXT NOT NULL DEFAULT 'ACCEPTED'
    CHECK (status IN ('ACCEPTED', 'REJECTED')),
  nonce TEXT NOT NULL DEFAULT '',
  source_ip TEXT NOT NULL DEFAULT '',
  received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  processed_at TIMESTAMPTZ,
  UNIQUE (tenant_id, webhook_id, idempotency_key)
);

CREATE INDEX IF NOT EXISTS idx_inbound_webhook_tenant
  ON inbound_webhook (tenant_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_inbound_webhook_delivery_list
  ON inbound_webhook_delivery (tenant_id, webhook_id, received_at DESC, delivery_id DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE inbound_webhook IS '业务系统反向 Webhook 回调配置：每个 webhook 独立 HMAC 密钥与时间窗';
COMMENT ON COLUMN inbound_webhook.webhook_id IS '回调配置唯一标识（UUIDv7），入站路径使用该值';
COMMENT ON COLUMN inbound_webhook.tenant_id IS '所属租户';
COMMENT ON COLUMN inbound_webhook.name IS '租户内唯一的回调配置名称';
COMMENT ON COLUMN inbound_webhook.description IS '备注说明';
COMMENT ON COLUMN inbound_webhook.secret_cipher IS 'HMAC 密钥的 AES-GCM 密文，不落明文';
COMMENT ON COLUMN inbound_webhook.status IS '状态：ACTIVE 可接收 / DISABLED 拒绝入站';
COMMENT ON COLUMN inbound_webhook.clock_skew_s IS '允许的请求时间戳偏差（秒），同时决定 nonce 保留窗口';
COMMENT ON COLUMN inbound_webhook.last_received_at IS '最近一次验签通过的入站时间';
COMMENT ON COLUMN inbound_webhook.created_at IS '创建时间';
COMMENT ON COLUMN inbound_webhook.updated_at IS '最后更新时间';

COMMENT ON TABLE inbound_webhook_delivery IS '入站 Webhook 投递结果：幂等键唯一约束保证重复投递不重复入库';
COMMENT ON COLUMN inbound_webhook_delivery.delivery_id IS '投递结果唯一标识（UUIDv7）';
COMMENT ON COLUMN inbound_webhook_delivery.tenant_id IS '所属租户';
COMMENT ON COLUMN inbound_webhook_delivery.webhook_id IS '对应 inbound_webhook.webhook_id';
COMMENT ON COLUMN inbound_webhook_delivery.idempotency_key IS '业务系统幂等键（请求头 X-IOV-Idempotency-Key 或报文体 idempotencyKey）';
COMMENT ON COLUMN inbound_webhook_delivery.request_digest IS '请求体 SHA-256；同键不同报文判定为幂等冲突';
COMMENT ON COLUMN inbound_webhook_delivery.event_type IS '业务事件类型';
COMMENT ON COLUMN inbound_webhook_delivery.payload IS '验签通过的原始 JSON 报文';
COMMENT ON COLUMN inbound_webhook_delivery.result IS '平台处理结果（JSON）';
COMMENT ON COLUMN inbound_webhook_delivery.status IS '处理状态：ACCEPTED 已受理 / REJECTED 已拒绝';
COMMENT ON COLUMN inbound_webhook_delivery.nonce IS '防重放随机串';
COMMENT ON COLUMN inbound_webhook_delivery.source_ip IS '入站来源 IP';
COMMENT ON COLUMN inbound_webhook_delivery.received_at IS '平台接收时间';
COMMENT ON COLUMN inbound_webhook_delivery.processed_at IS '处理完成时间';
