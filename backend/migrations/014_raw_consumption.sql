-- IOV-SDK PostgreSQL 迁移 014：原始报文消费的租户级策略
-- 对应《05-详细设计》§1.8/§1.10：运行时开关之外，允许按租户控制是否消费原始报文、
-- 是否继续向下游（映射 → 标准事件/订阅）下发。
--   consume：完整消费（落对象存储 + raw_ingested + 映射 + 标准事件 + 订阅分发）
--   retain ：只留存（落对象存储 + raw_ingested，不做映射与下发）
--   skip   ：直接跳过（不落对象存储、不产生事件，消费位点照常提交）
-- 未登记的租户按 consume 处理，与运行时开关默认值相互独立。

CREATE TABLE IF NOT EXISTS tenant_consumption_policy (
  tenant_id UUID PRIMARY KEY,
  mode TEXT NOT NULL DEFAULT 'consume'
    CHECK (mode IN ('consume', 'retain', 'skip')),
  updated_by TEXT NOT NULL DEFAULT '',
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE tenant_consumption_policy IS '租户级原始报文消费策略：控制 iov.raw 消费与下游下发';
COMMENT ON COLUMN tenant_consumption_policy.tenant_id IS '所属租户';
COMMENT ON COLUMN tenant_consumption_policy.mode IS '消费模式：consume 完整消费 / retain 仅留存 / skip 跳过';
COMMENT ON COLUMN tenant_consumption_policy.updated_by IS '最近一次修改人（token subject 或 system）';
COMMENT ON COLUMN tenant_consumption_policy.updated_at IS '最近一次修改时间';
