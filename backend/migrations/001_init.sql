-- IOV-SDK PostgreSQL / Citus 初始化 DDL
-- 对应《05-详细设计》§1.1、§1.7、§1.8、§3.1~§3.4、§4.3。
-- 本文件只包含平台核心所需表；Citus 分布键见文件末尾注释。

CREATE TABLE IF NOT EXISTS tenant (
  tenant_id UUID PRIMARY KEY,
  name TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN ('ACTIVE', 'SUSPENDED')),
  quotas JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS vendor (
  vendor_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  name TEXT NOT NULL,
  contact TEXT,
  sdk_version TEXT,
  license_terms TEXT,
  protocols JSONB NOT NULL DEFAULT '[]'::jsonb,
  compatibility JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_vendor_tenant ON vendor (tenant_id, created_at DESC, vendor_id DESC);

CREATE TABLE IF NOT EXISTS device_model (
  model_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  vendor_id UUID NOT NULL REFERENCES vendor (vendor_id),
  name TEXT NOT NULL,
  device_type TEXT NOT NULL,
  protocol TEXT NOT NULL,
  capabilities JSONB NOT NULL DEFAULT '[]'::jsonb,
  firmware_range TEXT,
  model_version TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_device_model_vendor ON device_model (tenant_id, vendor_id, created_at DESC);

CREATE TABLE IF NOT EXISTS site (
  site_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  name TEXT NOT NULL,
  type TEXT,
  parent_id UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS room (
  room_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  site_id UUID NOT NULL REFERENCES site (site_id),
  ward TEXT,
  name TEXT NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS asset (
  asset_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  device_id UUID,
  asset_no TEXT,
  location TEXT,
  status TEXT NOT NULL DEFAULT 'IN_SERVICE',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS device (
  device_id UUID NOT NULL,
  device_key TEXT NOT NULL,
  tenant_id UUID NOT NULL,
  driver_id UUID NOT NULL,
  model_id UUID NOT NULL,
  mapping_id UUID,
  site_id UUID,
  room_id UUID,
  asset_id UUID,
  firmware_version TEXT,
  cell_id TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN
    ('REGISTERED', 'ACTIVE', 'DEGRADED', 'OFFLINE', 'MIGRATING', 'RETIRED')),
  epoch BIGINT NOT NULL DEFAULT 0,
  install_location TEXT,
  ip INET,
  contact TEXT,
  labels JSONB NOT NULL DEFAULT '{}'::jsonb,
  last_heartbeat_at TIMESTAMPTZ,
  heartbeat_interval_s INTEGER NOT NULL DEFAULT 60,
  last_error JSONB,
  replaced_by UUID,
  replaced_at TIMESTAMPTZ,
  deleted_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, device_id),
  UNIQUE (tenant_id, device_key)
);
CREATE INDEX IF NOT EXISTS idx_device_cell_status ON device (cell_id, status);
CREATE INDEX IF NOT EXISTS idx_device_site_room ON device (tenant_id, site_id, room_id);
CREATE INDEX IF NOT EXISTS idx_device_tenant_created ON device (tenant_id, created_at DESC, device_id DESC);
CREATE INDEX IF NOT EXISTS idx_device_heartbeat ON device (status, last_heartbeat_at);

CREATE TABLE IF NOT EXISTS device_identity (
  device_id UUID NOT NULL,
  tenant_id UUID NOT NULL,
  auth_type TEXT NOT NULL CHECK (auth_type IN ('SECRET', 'CERT')),
  secret_hash TEXT,
  cert_fingerprint TEXT,
  issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  rotated_at TIMESTAMPTZ,
  revoked_at TIMESTAMPTZ,
  PRIMARY KEY (tenant_id, device_id)
);

CREATE TABLE IF NOT EXISTS device_topology (
  tenant_id UUID NOT NULL,
  parent_id UUID NOT NULL,
  child_id UUID NOT NULL,
  relation TEXT NOT NULL,
  PRIMARY KEY (tenant_id, parent_id, child_id, relation)
);

CREATE TABLE IF NOT EXISTS device_tag (
  tenant_id UUID NOT NULL,
  device_id UUID NOT NULL,
  key TEXT NOT NULL,
  value TEXT NOT NULL,
  PRIMARY KEY (tenant_id, device_id, key)
);

CREATE TABLE IF NOT EXISTS device_lease (
  tenant_id UUID NOT NULL,
  device_id UUID NOT NULL,
  cell_id TEXT NOT NULL,
  epoch BIGINT NOT NULL,
  lease_expiry TIMESTAMPTZ NOT NULL,
  PRIMARY KEY (tenant_id, device_id)
);

CREATE TABLE IF NOT EXISTS model_definition (
  definition_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  model_id TEXT NOT NULL,
  product_key TEXT NOT NULL,
  model_version TEXT NOT NULL,
  schema_version TEXT NOT NULL,
  spec JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT', 'PUBLISHED', 'DEPRECATED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  UNIQUE (tenant_id, model_id, model_version)
);
CREATE INDEX IF NOT EXISTS idx_model_definition_latest ON model_definition (tenant_id, model_id, created_at DESC);

CREATE TABLE IF NOT EXISTS mapping (
  mapping_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  mapping_key TEXT NOT NULL,
  mapping_version TEXT NOT NULL,
  model_id TEXT NOT NULL,
  scope JSONB NOT NULL,
  rules JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'DRAFT' CHECK (status IN ('DRAFT', 'ACTIVE', 'DEPRECATED')),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, mapping_key, mapping_version)
);
CREATE INDEX IF NOT EXISTS idx_mapping_lookup ON mapping (tenant_id, mapping_key, created_at DESC);

CREATE TABLE IF NOT EXISTS mapping_dictionary (
  tenant_id UUID NOT NULL,
  name TEXT NOT NULL,
  version TEXT NOT NULL,
  entries JSONB NOT NULL,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (tenant_id, name, version)
);

CREATE TABLE IF NOT EXISTS driver (
  driver_id UUID PRIMARY KEY,
  driver_key TEXT NOT NULL UNIQUE,
  protocol TEXT NOT NULL,
  current_version TEXT,
  compatibility JSONB NOT NULL DEFAULT '{}'::jsonb,
  signature JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS driver_version (
  driver_id UUID NOT NULL REFERENCES driver (driver_id) ON DELETE CASCADE,
  version TEXT NOT NULL,
  manifest JSONB NOT NULL,
  runtime TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'READY',
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  PRIMARY KEY (driver_id, version)
);

CREATE TABLE IF NOT EXISTS driver_instance (
  instance_id UUID PRIMARY KEY,
  driver_id UUID NOT NULL,
  version TEXT NOT NULL,
  cell_id TEXT NOT NULL,
  state TEXT NOT NULL,
  started_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_health JSONB
);

CREATE TABLE IF NOT EXISTS driver_health (
  instance_id UUID NOT NULL,
  ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  state TEXT NOT NULL,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb
);
CREATE INDEX IF NOT EXISTS idx_driver_health_instance ON driver_health (instance_id, ts DESC);

CREATE TABLE IF NOT EXISTS cell (
  cell_id TEXT PRIMARY KEY,
  region TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'ACTIVE' CHECK (status IN
    ('ACTIVE', 'SUSPECT', 'FAILED', 'FAILOVER', 'DRAINING', 'RETIRED')),
  endpoint JSONB NOT NULL DEFAULT '{}'::jsonb,
  capacity JSONB NOT NULL DEFAULT '{}'::jsonb,
  epoch BIGINT NOT NULL DEFAULT 0,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS command (
  command_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  device_id UUID NOT NULL,
  service TEXT NOT NULL,
  params JSONB NOT NULL DEFAULT '{}'::jsonb,
  state TEXT NOT NULL CHECK (state IN
    ('CREATED','QUEUED','SENT','ACKED','RUNNING','SUCCEEDED','REJECTED','FAILED','EXPIRED','TIMEOUT','CANCELED')),
  attempt INTEGER NOT NULL DEFAULT 0,
  timeout_ms INTEGER NOT NULL,
  idempotency_key TEXT,
  payload_hash TEXT NOT NULL,
  expires_at TIMESTAMPTZ NOT NULL,
  cell_id TEXT NOT NULL,
  epoch BIGINT NOT NULL,
  error JSONB,
  late_reply BOOLEAN NOT NULL DEFAULT FALSE,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  terminal_at TIMESTAMPTZ,
  UNIQUE (tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_command_device ON command (tenant_id, device_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_command_state ON command (state, expires_at);

CREATE TABLE IF NOT EXISTS command_attempt (
  command_id UUID NOT NULL,
  attempt INTEGER NOT NULL,
  ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  error JSONB,
  reply_state TEXT,
  PRIMARY KEY (command_id, attempt)
);

CREATE TABLE IF NOT EXISTS command_outbox (
  command_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  device_id UUID NOT NULL,
  topic TEXT NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING', 'SENT', 'FAILED')),
  retry_count INTEGER NOT NULL DEFAULT 0,
  next_retry_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_outbox_due ON command_outbox (status, next_retry_at);

CREATE TABLE IF NOT EXISTS config_version (
  version_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  version TEXT NOT NULL,
  revision BIGINT NOT NULL,
  scope JSONB NOT NULL,
  payload JSONB NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('DRAFT', 'CANARY', 'ACTIVE', 'ROLLED_BACK')),
  signature TEXT NOT NULL,
  rolled_back_from UUID,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  published_at TIMESTAMPTZ,
  UNIQUE (tenant_id, version, revision)
);
CREATE INDEX IF NOT EXISTS idx_config_version_latest ON config_version (tenant_id, version, revision DESC);

CREATE TABLE IF NOT EXISTS subscription (
  subscription_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  filter JSONB NOT NULL,
  target JSONB NOT NULL,
  cursor TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS audit_log (
  audit_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  actor TEXT NOT NULL,
  action TEXT NOT NULL,
  target TEXT NOT NULL,
  before JSONB,
  after JSONB,
  ts TIMESTAMPTZ NOT NULL DEFAULT now(),
  result TEXT NOT NULL,
  security_critical BOOLEAN NOT NULL DEFAULT FALSE,
  prev_hash TEXT NOT NULL,
  hash TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_audit_tenant_ts ON audit_log (tenant_id, ts DESC, audit_id DESC);

CREATE TABLE IF NOT EXISTS audit_head (
  tenant_id UUID PRIMARY KEY,
  last_hash TEXT NOT NULL,
  last_audit_id UUID NOT NULL,
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS masking_policy (
  policy_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  field TEXT NOT NULL,
  level TEXT NOT NULL CHECK (level IN ('L1','L2','L3','L4')),
  strategy TEXT NOT NULL,
  roles JSONB NOT NULL DEFAULT '[]'::jsonb,
  UNIQUE (tenant_id, field)
);

CREATE TABLE IF NOT EXISTS pending_governance (
  pending_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  mapping_id UUID,
  device_id UUID,
  kind TEXT NOT NULL,
  source_path TEXT,
  raw_value TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  resolved_at TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS import_task (
  task_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  status TEXT NOT NULL DEFAULT 'RUNNING' CHECK (status IN ('RUNNING','COMPLETED','FAILED')),
  total INTEGER NOT NULL DEFAULT 0,
  accepted INTEGER NOT NULL DEFAULT 0,
  rejected INTEGER NOT NULL DEFAULT 0,
  failures JSONB NOT NULL DEFAULT '[]'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS export_task (
  task_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  data_type TEXT NOT NULL,
  format TEXT NOT NULL,
  request JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED')),
  row_count BIGINT NOT NULL DEFAULT 0,
  object_key TEXT,
  download_url TEXT,
  error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_export_task_pending ON export_task (status, created_at);

CREATE TABLE IF NOT EXISTS replay_task (
  task_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  request JSONB NOT NULL,
  status TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','RUNNING','COMPLETED','FAILED')),
  processed BIGINT NOT NULL DEFAULT 0,
  failed BIGINT NOT NULL DEFAULT 0,
  error JSONB,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS api_credential (
  access_key TEXT PRIMARY KEY,
  tenant_id UUID NOT NULL,
  actor TEXT NOT NULL,
  secret_hash TEXT NOT NULL,
  roles JSONB NOT NULL DEFAULT '[]'::jsonb,
  scopes JSONB NOT NULL DEFAULT '[]'::jsonb,
  revoked_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Citus 分布建议（在启用 Citus 的环境执行）：
-- SELECT create_distributed_table('device', 'tenant_id');
-- SELECT create_distributed_table('device_lease', 'tenant_id');
-- SELECT create_distributed_table('command', 'tenant_id');
-- SELECT create_distributed_table('command_attempt', 'command_id');
-- SELECT create_distributed_table('command_outbox', 'tenant_id');
-- SELECT create_reference_table('vendor');
-- SELECT create_reference_table('device_model');
-- SELECT create_reference_table('site');
-- SELECT create_reference_table('room');
-- SELECT create_reference_table('cell');

-- =========================================================================
-- 表与字段注释（规范：所有新增表/字段必须在同一变更脚本内补充 COMMENT）；
-- 中文说明面向运维与数据治理，修改字段语义时必须同步更新。
-- =========================================================================

COMMENT ON TABLE tenant IS '租户主表：平台多租户隔离的根实体';
COMMENT ON COLUMN tenant.tenant_id IS '租户唯一标识（UUID）';
COMMENT ON COLUMN tenant.name IS '租户名称';
COMMENT ON COLUMN tenant.status IS '租户状态：ACTIVE 正常，SUSPENDED 停用';
COMMENT ON COLUMN tenant.quotas IS '租户配额（设备数/连接数/QPS/存储/指令数）';
COMMENT ON COLUMN tenant.created_at IS '创建时间';
COMMENT ON COLUMN tenant.updated_at IS '最后更新时间';

COMMENT ON TABLE vendor IS '厂商目录：设备厂商及其协议与兼容信息';
COMMENT ON COLUMN vendor.vendor_id IS '厂商唯一标识（UUID）';
COMMENT ON COLUMN vendor.tenant_id IS '所属租户';
COMMENT ON COLUMN vendor.name IS '厂商名称';
COMMENT ON COLUMN vendor.contact IS '厂商联系人信息';
COMMENT ON COLUMN vendor.sdk_version IS '厂商 SDK 版本';
COMMENT ON COLUMN vendor.license_terms IS '许可条款摘要';
COMMENT ON COLUMN vendor.protocols IS '支持的协议列表（JSON 数组）';
COMMENT ON COLUMN vendor.compatibility IS '兼容性矩阵（JSON 对象）';
COMMENT ON COLUMN vendor.created_at IS '创建时间';
COMMENT ON COLUMN vendor.updated_at IS '最后更新时间';

COMMENT ON TABLE device_model IS '设备型号目录：型号与协议/能力/固件范围';
COMMENT ON COLUMN device_model.model_id IS '设备型号唯一标识（UUID）';
COMMENT ON COLUMN device_model.tenant_id IS '所属租户';
COMMENT ON COLUMN device_model.vendor_id IS '所属厂商';
COMMENT ON COLUMN device_model.name IS '型号名称';
COMMENT ON COLUMN device_model.device_type IS '设备类型（如 ECG/监护仪）';
COMMENT ON COLUMN device_model.protocol IS '接入协议（如 mqtt5/modbus）';
COMMENT ON COLUMN device_model.capabilities IS '能力列表（JSON 数组）';
COMMENT ON COLUMN device_model.firmware_range IS '支持固件版本范围表达式';
COMMENT ON COLUMN device_model.model_version IS '型号版本（semver）';
COMMENT ON COLUMN device_model.created_at IS '创建时间';
COMMENT ON COLUMN device_model.updated_at IS '最后更新时间';

COMMENT ON TABLE site IS '站点表：院区/楼栋等层级位置';
COMMENT ON COLUMN site.site_id IS '站点唯一标识（UUID）';
COMMENT ON COLUMN site.tenant_id IS '所属租户';
COMMENT ON COLUMN site.name IS '站点名称';
COMMENT ON COLUMN site.type IS '站点类型';
COMMENT ON COLUMN site.parent_id IS '父站点 ID（层级关系）';
COMMENT ON COLUMN site.created_at IS '创建时间';
COMMENT ON COLUMN site.updated_at IS '最后更新时间';

COMMENT ON TABLE room IS '房间表：站点下的具体房间/病区';
COMMENT ON COLUMN room.room_id IS '房间唯一标识（UUID）';
COMMENT ON COLUMN room.tenant_id IS '所属租户';
COMMENT ON COLUMN room.site_id IS '所属站点';
COMMENT ON COLUMN room.ward IS '病区/楼层描述';
COMMENT ON COLUMN room.name IS '房间名称';
COMMENT ON COLUMN room.created_at IS '创建时间';
COMMENT ON COLUMN room.updated_at IS '最后更新时间';

COMMENT ON TABLE asset IS '资产表：医疗设备资产台账（与设备实例解耦）';
COMMENT ON COLUMN asset.asset_id IS '资产唯一标识（UUID）';
COMMENT ON COLUMN asset.tenant_id IS '所属租户';
COMMENT ON COLUMN asset.device_id IS '当前绑定设备 ID';
COMMENT ON COLUMN asset.asset_no IS '资产编号';
COMMENT ON COLUMN asset.location IS '资产位置描述';
COMMENT ON COLUMN asset.status IS '资产状态（如 IN_SERVICE）';
COMMENT ON COLUMN asset.created_at IS '创建时间';
COMMENT ON COLUMN asset.updated_at IS '最后更新时间';

COMMENT ON TABLE device IS '设备实例主表：身份、型号映射、Cell 归属与生命周期状态';
COMMENT ON COLUMN device.device_id IS '设备唯一标识（UUIDv7）';
COMMENT ON COLUMN device.device_key IS '租户内设备业务唯一键';
COMMENT ON COLUMN device.tenant_id IS '所属租户';
COMMENT ON COLUMN device.driver_id IS '绑定驱动 ID';
COMMENT ON COLUMN device.model_id IS '绑定设备型号 ID';
COMMENT ON COLUMN device.mapping_id IS '绑定映射版本 ID（可空）';
COMMENT ON COLUMN device.site_id IS '所属站点';
COMMENT ON COLUMN device.room_id IS '所属房间';
COMMENT ON COLUMN device.asset_id IS '关联资产';
COMMENT ON COLUMN device.firmware_version IS '设备固件版本';
COMMENT ON COLUMN device.cell_id IS '当前归属 Cell';
COMMENT ON COLUMN device.status IS '生命周期状态：REGISTERED/ACTIVE/DEGRADED/OFFLINE/MIGRATING/RETIRED';
COMMENT ON COLUMN device.epoch IS '归属租约 epoch，用于 fencing 旧写入';
COMMENT ON COLUMN device.install_location IS '安装位置描述';
COMMENT ON COLUMN device.ip IS '设备 IP 地址';
COMMENT ON COLUMN device.contact IS '责任人联系方式';
COMMENT ON COLUMN device.labels IS '扩展标签（JSON 对象）';
COMMENT ON COLUMN device.last_heartbeat_at IS '最近心跳时间';
COMMENT ON COLUMN device.heartbeat_interval_s IS '心跳周期（秒），离线判定为 3 倍';
COMMENT ON COLUMN device.last_error IS '最近一次错误/状态原因（JSON）';
COMMENT ON COLUMN device.replaced_by IS '替换后的新设备 ID';
COMMENT ON COLUMN device.replaced_at IS '替换发生时间';
COMMENT ON COLUMN device.deleted_at IS '软删除时间';
COMMENT ON COLUMN device.created_at IS '创建时间';
COMMENT ON COLUMN device.updated_at IS '最后更新时间';

COMMENT ON TABLE device_identity IS '设备接入凭证：密钥哈希或证书指纹';
COMMENT ON COLUMN device_identity.device_id IS '设备唯一标识';
COMMENT ON COLUMN device_identity.tenant_id IS '所属租户';
COMMENT ON COLUMN device_identity.auth_type IS '认证类型：SECRET 密钥 / CERT 证书';
COMMENT ON COLUMN device_identity.secret_hash IS '设备密钥哈希（不存明文）';
COMMENT ON COLUMN device_identity.cert_fingerprint IS '证书指纹';
COMMENT ON COLUMN device_identity.issued_at IS '凭证签发时间';
COMMENT ON COLUMN device_identity.rotated_at IS '最近轮换时间';
COMMENT ON COLUMN device_identity.revoked_at IS '吊销时间';

COMMENT ON TABLE device_topology IS '设备拓扑：父子/网关与子设备关系';
COMMENT ON COLUMN device_topology.tenant_id IS '所属租户';
COMMENT ON COLUMN device_topology.parent_id IS '父设备 ID';
COMMENT ON COLUMN device_topology.child_id IS '子设备 ID';
COMMENT ON COLUMN device_topology.relation IS '拓扑关系类型';

COMMENT ON TABLE device_tag IS '设备标签：键值对扩展属性';
COMMENT ON COLUMN device_tag.tenant_id IS '所属租户';
COMMENT ON COLUMN device_tag.device_id IS '设备唯一标识';
COMMENT ON COLUMN device_tag.key IS '标签键';
COMMENT ON COLUMN device_tag.value IS '标签值';

COMMENT ON TABLE device_lease IS '设备归属租约：Cell 切换时的 epoch fencing 依据';
COMMENT ON COLUMN device_lease.tenant_id IS '所属租户';
COMMENT ON COLUMN device_lease.device_id IS '设备唯一标识';
COMMENT ON COLUMN device_lease.cell_id IS '租约归属 Cell';
COMMENT ON COLUMN device_lease.epoch IS '租约 epoch，单调递增';
COMMENT ON COLUMN device_lease.lease_expiry IS '租约过期时间';

COMMENT ON TABLE model_definition IS '物模型定义：属性/事件/服务及版本（不可变）';
COMMENT ON COLUMN model_definition.definition_id IS '定义唯一标识（UUID）';
COMMENT ON COLUMN model_definition.tenant_id IS '所属租户';
COMMENT ON COLUMN model_definition.model_id IS '业务模型标识（跨版本稳定）';
COMMENT ON COLUMN model_definition.product_key IS '产品 Key';
COMMENT ON COLUMN model_definition.model_version IS '模型版本（semver）';
COMMENT ON COLUMN model_definition.schema_version IS 'schema 版本（semver）';
COMMENT ON COLUMN model_definition.spec IS '属性/事件/服务定义（JSON）';
COMMENT ON COLUMN model_definition.status IS '状态：DRAFT/PUBLISHED/DEPRECATED';
COMMENT ON COLUMN model_definition.created_at IS '创建时间';
COMMENT ON COLUMN model_definition.published_at IS '发布时间';

COMMENT ON TABLE mapping IS '接入映射：原始字段到标准模型的规则版本（不可变）';
COMMENT ON COLUMN mapping.mapping_id IS '映射唯一标识（UUID）';
COMMENT ON COLUMN mapping.tenant_id IS '所属租户';
COMMENT ON COLUMN mapping.mapping_key IS '映射业务键（跨版本稳定）';
COMMENT ON COLUMN mapping.mapping_version IS '映射版本（semver）';
COMMENT ON COLUMN mapping.model_id IS '目标物模型标识';
COMMENT ON COLUMN mapping.scope IS '生效范围（device/model/tenant，JSON）';
COMMENT ON COLUMN mapping.rules IS '映射规则列表（JSON）';
COMMENT ON COLUMN mapping.status IS '状态：DRAFT/ACTIVE/DEPRECATED';
COMMENT ON COLUMN mapping.created_at IS '创建时间';
COMMENT ON COLUMN mapping.updated_at IS '最后更新时间';

COMMENT ON TABLE mapping_dictionary IS '映射字典：枚举/编码翻译表';
COMMENT ON COLUMN mapping_dictionary.tenant_id IS '所属租户';
COMMENT ON COLUMN mapping_dictionary.name IS '字典名称';
COMMENT ON COLUMN mapping_dictionary.version IS '字典版本';
COMMENT ON COLUMN mapping_dictionary.entries IS '字典条目（JSON 对象）';
COMMENT ON COLUMN mapping_dictionary.created_at IS '创建时间';

COMMENT ON TABLE driver IS '驱动主表：协议驱动及当前版本';
COMMENT ON COLUMN driver.driver_id IS '驱动唯一标识（UUID）';
COMMENT ON COLUMN driver.driver_key IS '驱动业务键（唯一）';
COMMENT ON COLUMN driver.protocol IS '协议名称';
COMMENT ON COLUMN driver.current_version IS '当前生效版本（semver）';
COMMENT ON COLUMN driver.compatibility IS '平台兼容矩阵（JSON）';
COMMENT ON COLUMN driver.signature IS '驱动签名信息（JSON）';
COMMENT ON COLUMN driver.created_at IS '创建时间';
COMMENT ON COLUMN driver.updated_at IS '最后更新时间';

COMMENT ON TABLE driver_version IS '驱动版本：manifest 与运行时镜像（不可变）';
COMMENT ON COLUMN driver_version.driver_id IS '所属驱动';
COMMENT ON COLUMN driver_version.version IS '驱动版本（semver）';
COMMENT ON COLUMN driver_version.manifest IS '驱动 manifest（JSON）';
COMMENT ON COLUMN driver_version.runtime IS '运行时 OCI 镜像地址';
COMMENT ON COLUMN driver_version.status IS '版本状态（如 READY）';
COMMENT ON COLUMN driver_version.created_at IS '创建时间';

COMMENT ON TABLE driver_instance IS '驱动实例：某 Cell 上运行的驱动版本';
COMMENT ON COLUMN driver_instance.instance_id IS '实例唯一标识';
COMMENT ON COLUMN driver_instance.driver_id IS '所属驱动';
COMMENT ON COLUMN driver_instance.version IS '运行版本';
COMMENT ON COLUMN driver_instance.cell_id IS '所在 Cell';
COMMENT ON COLUMN driver_instance.state IS '实例状态';
COMMENT ON COLUMN driver_instance.started_at IS '启动时间';
COMMENT ON COLUMN driver_instance.last_health IS '最近健康快照（JSON）';

COMMENT ON TABLE driver_health IS '驱动健康时序：实例健康上报历史';
COMMENT ON COLUMN driver_health.instance_id IS '驱动实例 ID';
COMMENT ON COLUMN driver_health.ts IS '上报时间';
COMMENT ON COLUMN driver_health.state IS '健康状态';
COMMENT ON COLUMN driver_health.metrics IS '健康指标（JSON）';

COMMENT ON TABLE cell IS 'Cell 注册表：区域内的接入与计算单元';
COMMENT ON COLUMN cell.cell_id IS 'Cell 唯一标识';
COMMENT ON COLUMN cell.region IS '所属区域';
COMMENT ON COLUMN cell.status IS 'Cell 状态：ACTIVE/SUSPECT/FAILED/FAILOVER/DRAINING/RETIRED';
COMMENT ON COLUMN cell.endpoint IS '接入端点列表（JSON）';
COMMENT ON COLUMN cell.capacity IS '容量与权重配置（JSON）';
COMMENT ON COLUMN cell.epoch IS 'Cell epoch，随归属变更单调递增';
COMMENT ON COLUMN cell.updated_at IS '最后更新时间';

COMMENT ON TABLE command IS '指令主表：下行服务调用及状态机';
COMMENT ON COLUMN command.command_id IS '指令唯一标识（UUIDv7）';
COMMENT ON COLUMN command.tenant_id IS '所属租户';
COMMENT ON COLUMN command.device_id IS '目标设备';
COMMENT ON COLUMN command.service IS '目标服务/动作键';
COMMENT ON COLUMN command.params IS '调用参数（JSON）';
COMMENT ON COLUMN command.state IS '指令状态机当前状态';
COMMENT ON COLUMN command.attempt IS '已尝试投递次数';
COMMENT ON COLUMN command.timeout_ms IS '设备执行超时（毫秒）';
COMMENT ON COLUMN command.idempotency_key IS '幂等键（租户内唯一，可空）';
COMMENT ON COLUMN command.payload_hash IS '请求参数摘要，用于幂等冲突判定';
COMMENT ON COLUMN command.expires_at IS '排队/执行过期时间';
COMMENT ON COLUMN command.cell_id IS '下发时归属 Cell';
COMMENT ON COLUMN command.epoch IS '下发时归属 epoch';
COMMENT ON COLUMN command.error IS '失败原因（JSON）';
COMMENT ON COLUMN command.late_reply IS '是否收到迟到回执';
COMMENT ON COLUMN command.created_at IS '创建时间';
COMMENT ON COLUMN command.updated_at IS '最后更新时间';
COMMENT ON COLUMN command.terminal_at IS '进入终态时间';

COMMENT ON TABLE command_attempt IS '指令投递/回执尝试明细';
COMMENT ON COLUMN command_attempt.command_id IS '所属指令';
COMMENT ON COLUMN command_attempt.attempt IS '尝试序号';
COMMENT ON COLUMN command_attempt.ts IS '记录时间';
COMMENT ON COLUMN command_attempt.error IS '本次尝试错误（JSON）';
COMMENT ON COLUMN command_attempt.reply_state IS '设备回执状态原文';

COMMENT ON TABLE command_outbox IS '指令事务性 Outbox：先落库再投递 Redpanda';
COMMENT ON COLUMN command_outbox.command_id IS '关联指令（同时作为 Outbox 主键）';
COMMENT ON COLUMN command_outbox.tenant_id IS '所属租户';
COMMENT ON COLUMN command_outbox.device_id IS '目标设备（用于分区键）';
COMMENT ON COLUMN command_outbox.topic IS '目标 Kafka Topic';
COMMENT ON COLUMN command_outbox.payload IS '待投递消息体（JSON）';
COMMENT ON COLUMN command_outbox.status IS '投递状态：PENDING/SENT/FAILED';
COMMENT ON COLUMN command_outbox.retry_count IS '失败重试次数';
COMMENT ON COLUMN command_outbox.next_retry_at IS '下次重试时间（指数退避）';
COMMENT ON COLUMN command_outbox.created_at IS '创建时间';
COMMENT ON COLUMN command_outbox.updated_at IS '最后更新时间';

COMMENT ON TABLE config_version IS '配置版本：灰度、签名、回滚与漂移检测';
COMMENT ON COLUMN config_version.version_id IS '配置版本唯一标识';
COMMENT ON COLUMN config_version.tenant_id IS '所属租户';
COMMENT ON COLUMN config_version.version IS '配置版本号（semver）';
COMMENT ON COLUMN config_version.revision IS '同版本内的单调修订号';
COMMENT ON COLUMN config_version.scope IS '生效范围（租户/Cell/站点/百分比）';
COMMENT ON COLUMN config_version.payload IS '配置内容（JSON）';
COMMENT ON COLUMN config_version.status IS '状态：DRAFT/CANARY/ACTIVE/ROLLED_BACK';
COMMENT ON COLUMN config_version.signature IS '配置签名（防篡改）';
COMMENT ON COLUMN config_version.rolled_back_from IS '回滚来源版本 ID';
COMMENT ON COLUMN config_version.created_at IS '创建时间';
COMMENT ON COLUMN config_version.published_at IS '发布时间';

COMMENT ON TABLE subscription IS '北向订阅：事件推送过滤与目标';
COMMENT ON COLUMN subscription.subscription_id IS '订阅唯一标识';
COMMENT ON COLUMN subscription.tenant_id IS '所属租户';
COMMENT ON COLUMN subscription."filter" IS '订阅过滤条件（JSON：设备/站点/事件类型/级别）';
COMMENT ON COLUMN subscription.target IS '推送目标（MQTT topic 或 Webhook URL）';
COMMENT ON COLUMN subscription.cursor IS '最近投递游标';
COMMENT ON COLUMN subscription.created_at IS '创建时间';
COMMENT ON COLUMN subscription.updated_at IS '最后更新时间';

COMMENT ON TABLE audit_log IS '审计日志：按租户串联的防篡改哈希链';
COMMENT ON COLUMN audit_log.audit_id IS '审计记录唯一标识';
COMMENT ON COLUMN audit_log.tenant_id IS '所属租户';
COMMENT ON COLUMN audit_log.actor IS '操作主体';
COMMENT ON COLUMN audit_log.action IS '操作动作';
COMMENT ON COLUMN audit_log.target IS '操作目标资源';
COMMENT ON COLUMN audit_log."before" IS '变更前快照（JSON）';
COMMENT ON COLUMN audit_log."after" IS '变更后快照（JSON）';
COMMENT ON COLUMN audit_log.ts IS '事件时间';
COMMENT ON COLUMN audit_log.result IS '操作结果';
COMMENT ON COLUMN audit_log.security_critical IS '是否安全关键审计';
COMMENT ON COLUMN audit_log.prev_hash IS '链上前一条记录哈希';
COMMENT ON COLUMN audit_log.hash IS '本条记录哈希（HMAC-SHA256）';

COMMENT ON TABLE audit_head IS '审计链头：每租户最后一条审计哈希';
COMMENT ON COLUMN audit_head.tenant_id IS '所属租户';
COMMENT ON COLUMN audit_head.last_hash IS '最后一条审计记录哈希';
COMMENT ON COLUMN audit_head.last_audit_id IS '最后一条审计记录 ID';
COMMENT ON COLUMN audit_head.updated_at IS '最后更新时间';

COMMENT ON TABLE masking_policy IS '脱敏策略：L1~L4 字段分级与按角色可见性';
COMMENT ON COLUMN masking_policy.policy_id IS '策略唯一标识';
COMMENT ON COLUMN masking_policy.tenant_id IS '所属租户';
COMMENT ON COLUMN masking_policy.field IS '字段路径（如 payload.phone）';
COMMENT ON COLUMN masking_policy.level IS '脱敏等级：L1/L2/L3/L4';
COMMENT ON COLUMN masking_policy.strategy IS '脱敏算法（mask/email/phone/hash）';
COMMENT ON COLUMN masking_policy.roles IS '可直接查看明文的角色列表';

COMMENT ON TABLE pending_governance IS '待治理项：未知枚举/字典编码等待人工确认';
COMMENT ON COLUMN pending_governance.pending_id IS '待治理项唯一标识';
COMMENT ON COLUMN pending_governance.tenant_id IS '所属租户';
COMMENT ON COLUMN pending_governance.mapping_id IS '关联映射版本';
COMMENT ON COLUMN pending_governance.device_id IS '关联设备';
COMMENT ON COLUMN pending_governance.kind IS '治理类型（enum/lookup 等）';
COMMENT ON COLUMN pending_governance.source_path IS '原始报文中的字段路径';
COMMENT ON COLUMN pending_governance.raw_value IS '未识别的原始值';
COMMENT ON COLUMN pending_governance.created_at IS '创建时间';
COMMENT ON COLUMN pending_governance.resolved_at IS '确认完成时间';

COMMENT ON TABLE import_task IS '设备批量导入任务及逐行失败明细';
COMMENT ON COLUMN import_task.task_id IS '导入任务唯一标识';
COMMENT ON COLUMN import_task.tenant_id IS '所属租户';
COMMENT ON COLUMN import_task.status IS '任务状态：RUNNING/COMPLETED/FAILED';
COMMENT ON COLUMN import_task.total IS '总行数';
COMMENT ON COLUMN import_task.accepted IS '成功行数';
COMMENT ON COLUMN import_task.rejected IS '失败行数';
COMMENT ON COLUMN import_task.failures IS '失败明细（JSON 数组）';
COMMENT ON COLUMN import_task.created_at IS '创建时间';
COMMENT ON COLUMN import_task.updated_at IS '最后更新时间';

COMMENT ON TABLE export_task IS '异步导出任务：Parquet/JSON 与签名下载链接';
COMMENT ON COLUMN export_task.task_id IS '导出任务唯一标识';
COMMENT ON COLUMN export_task.tenant_id IS '所属租户';
COMMENT ON COLUMN export_task.data_type IS '导出数据类型：devices/telemetry/events/alarms/audit';
COMMENT ON COLUMN export_task.format IS '导出格式：parquet/json';
COMMENT ON COLUMN export_task.request IS '导出请求参数与调用方角色（JSON）';
COMMENT ON COLUMN export_task.status IS '任务状态：PENDING/RUNNING/COMPLETED/FAILED';
COMMENT ON COLUMN export_task.row_count IS '导出行数';
COMMENT ON COLUMN export_task.object_key IS '对象存储中的文件 Key';
COMMENT ON COLUMN export_task.download_url IS '预签名下载地址';
COMMENT ON COLUMN export_task.error IS '失败原因（JSON）';
COMMENT ON COLUMN export_task.created_at IS '创建时间';
COMMENT ON COLUMN export_task.updated_at IS '最后更新时间';

COMMENT ON TABLE replay_task IS '事件回放任务：按时间窗重放并保留追溯链';
COMMENT ON COLUMN replay_task.task_id IS '回放任务唯一标识';
COMMENT ON COLUMN replay_task.tenant_id IS '所属租户';
COMMENT ON COLUMN replay_task.request IS '回放请求参数（JSON）';
COMMENT ON COLUMN replay_task.status IS '任务状态：PENDING/RUNNING/COMPLETED/FAILED';
COMMENT ON COLUMN replay_task.processed IS '已处理条数';
COMMENT ON COLUMN replay_task.failed IS '失败条数';
COMMENT ON COLUMN replay_task.error IS '失败原因（JSON）';
COMMENT ON COLUMN replay_task.created_at IS '创建时间';
COMMENT ON COLUMN replay_task.updated_at IS '最后更新时间';

COMMENT ON TABLE api_credential IS 'AK/SK 凭证：北向 API 机器身份与权限';
COMMENT ON COLUMN api_credential.access_key IS '访问密钥 Access Key（唯一）';
COMMENT ON COLUMN api_credential.tenant_id IS '所属租户';
COMMENT ON COLUMN api_credential.actor IS '凭证绑定的操作主体';
COMMENT ON COLUMN api_credential.secret_hash IS 'Secret Key 的加密存储（AES-GCM）';
COMMENT ON COLUMN api_credential.roles IS '授予的角色列表';
COMMENT ON COLUMN api_credential.scopes IS '授予的权限范围列表';
COMMENT ON COLUMN api_credential.revoked_at IS '吊销时间';
COMMENT ON COLUMN api_credential.created_at IS '创建时间';

