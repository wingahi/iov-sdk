-- IOV-SDK PostgreSQL 迁移 003：设备激活时间与配置下发记录
-- 对应《05-详细设计》§1.6 设备生命周期、§1.13 配置版本与分发。

ALTER TABLE device ADD COLUMN IF NOT EXISTS activated_at TIMESTAMPTZ;

CREATE TABLE IF NOT EXISTS config_delivery (
  delivery_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  target_type TEXT NOT NULL CHECK (target_type IN ('DEVICE', 'EDGE')),
  target_id TEXT NOT NULL,
  version_id UUID NOT NULL,
  version TEXT NOT NULL,
  revision BIGINT NOT NULL,
  delivered_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, target_type, target_id, version_id, revision)
);

CREATE INDEX IF NOT EXISTS idx_config_delivery_target
  ON config_delivery (tenant_id, target_type, target_id, delivered_at DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON COLUMN device.activated_at IS '首次进入 ACTIVE 状态的时间（设备激活时间）';

COMMENT ON TABLE config_delivery IS '配置下发记录：设备/边缘代理拉取期望配置的投递凭证';
COMMENT ON COLUMN config_delivery.delivery_id IS '下发记录唯一标识（UUIDv7）';
COMMENT ON COLUMN config_delivery.tenant_id IS '所属租户';
COMMENT ON COLUMN config_delivery.target_type IS '下发目标类型：DEVICE 设备 / EDGE 边缘代理';
COMMENT ON COLUMN config_delivery.target_id IS '下发目标标识：设备 UUID 或边缘代理标识';
COMMENT ON COLUMN config_delivery.version_id IS '配置版本唯一标识（config_version.version_id）';
COMMENT ON COLUMN config_delivery.version IS '配置版本号（semver）';
COMMENT ON COLUMN config_delivery.revision IS '同版本内的单调修订号';
COMMENT ON COLUMN config_delivery.delivered_at IS '最近一次下发/拉取成功时间';
COMMENT ON COLUMN config_delivery.created_at IS '创建时间';
COMMENT ON COLUMN config_delivery.updated_at IS '最后更新时间';
