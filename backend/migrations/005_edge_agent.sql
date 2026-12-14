-- IOV-SDK PostgreSQL 迁移 005：边缘代理注册与本地阈值规则
-- 对应《05-详细设计》§1.12 edge-agent、§1.13 配置分发与《02》FR-80~84。
-- 边缘代理为可嵌入的本地运行时；平台侧仅保存其注册信息与期望阈值规则，
-- 原始 spool、告警状态与补传游标保留在边缘本地，不落平台数据库。

CREATE TABLE IF NOT EXISTS edge_agent (
  tenant_id UUID NOT NULL,
  edge_id TEXT NOT NULL,
  name TEXT,
  cell_id TEXT,
  site_id UUID,
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'OFFLINE', 'DISABLED')),
  threshold_rules JSONB NOT NULL DEFAULT '[]'::jsonb,
  spool_max_days INTEGER NOT NULL DEFAULT 7 CHECK (spool_max_days > 0),
  spool_max_disk_ratio NUMERIC(5, 4) NOT NULL DEFAULT 0.2000
    CHECK (spool_max_disk_ratio > 0 AND spool_max_disk_ratio <= 1),
  last_seen_at TIMESTAMPTZ,
  last_ingest_at TIMESTAMPTZ,
  last_flush_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, edge_id)
);

CREATE INDEX IF NOT EXISTS idx_edge_agent_status
  ON edge_agent (tenant_id, status, updated_at DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE edge_agent IS '边缘代理注册信息：本地归一/阈值规则/断网补传的期望配置';
COMMENT ON COLUMN edge_agent.tenant_id IS '所属租户';
COMMENT ON COLUMN edge_agent.edge_id IS '边缘代理业务标识（租户内唯一）';
COMMENT ON COLUMN edge_agent.name IS '边缘代理名称';
COMMENT ON COLUMN edge_agent.cell_id IS '边缘归属 Cell，用于配置灰度与路由';
COMMENT ON COLUMN edge_agent.site_id IS '边缘归属站点';
COMMENT ON COLUMN edge_agent.status IS '代理状态：ACTIVE 在线 / OFFLINE 离线 / DISABLED 停用';
COMMENT ON COLUMN edge_agent.threshold_rules IS '本地阈值规则数组（field/op/threshold/code/level/message/ruleId）';
COMMENT ON COLUMN edge_agent.spool_max_days IS '本地 spool 最长保留天数';
COMMENT ON COLUMN edge_agent.spool_max_disk_ratio IS '本地 spool 磁盘占用上限比例（0~1）';
COMMENT ON COLUMN edge_agent.last_seen_at IS '最近一次与平台交互时间';
COMMENT ON COLUMN edge_agent.last_ingest_at IS '最近一次本地归一入队时间';
COMMENT ON COLUMN edge_agent.last_flush_at IS '最近一次补传成功时间';
COMMENT ON COLUMN edge_agent.created_at IS '创建时间';
COMMENT ON COLUMN edge_agent.updated_at IS '最后更新时间';

-- Citus 分布建议（在启用 Citus 的环境执行）：
-- SELECT create_distributed_table('edge_agent', 'tenant_id');
