-- 驱动运行时（OCI 拉取、容器监督、IPC、崩溃熔断与健康采集）
-- 《05-详细设计》§1.2/§1.3、FR-17/20~24。

ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS container_id TEXT;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS image_digest TEXT;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS ipc_socket TEXT;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS init_config JSONB;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS restart_count INTEGER NOT NULL DEFAULT 0;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS last_error TEXT;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS stopped_at TIMESTAMPTZ;
ALTER TABLE driver_instance ADD COLUMN IF NOT EXISTS updated_at TIMESTAMPTZ NOT NULL DEFAULT now();

-- 同一 Cell 内同一驱动版本只允许一个活跃实例（升级期间不同版本可并行）。
CREATE UNIQUE INDEX IF NOT EXISTS uq_driver_instance_active
  ON driver_instance (driver_id, version, cell_id)
  WHERE state NOT IN ('STOPPED', 'FAILED');

CREATE INDEX IF NOT EXISTS idx_driver_instance_cell_state
  ON driver_instance (cell_id, state);

ALTER TABLE driver_health ADD COLUMN IF NOT EXISTS driver_id UUID;
ALTER TABLE driver_health ADD COLUMN IF NOT EXISTS restarts INTEGER NOT NULL DEFAULT 0;

COMMENT ON COLUMN driver_instance.container_id IS '沙箱容器/进程 ID（持久化用于后端重启后对账/接管）';
COMMENT ON COLUMN driver_instance.image_digest IS 'OCI manifest 不可变 digest';
COMMENT ON COLUMN driver_instance.ipc_socket IS '驱动 IPC Unix socket 路径';
COMMENT ON COLUMN driver_instance.init_config IS '启动注入的租户与配置快照（不含短期凭据），用于后端重启后重新 init';
COMMENT ON COLUMN driver_instance.restart_count IS '崩溃自动拉起与启动失败重试累计次数';
COMMENT ON COLUMN driver_instance.last_error IS '最近一次失败原因';
COMMENT ON COLUMN driver_instance.stopped_at IS '停止时间';
COMMENT ON COLUMN driver_health.driver_id IS '所属驱动';
COMMENT ON COLUMN driver_health.restarts IS '该实例累计重启次数';
