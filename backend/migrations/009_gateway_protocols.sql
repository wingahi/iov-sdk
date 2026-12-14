-- IOV-SDK PostgreSQL 迁移 009：南向协议网关实例、连接会话与点位映射
-- 对应《04-总体设计》§3.6 协议接入矩阵、《05-详细设计》§1.2 driver-framework、§4.4 MQTT Topic。
-- 网关只保存连接配置与映射，不保存设备业务事件；上行统一写入 Kafka iov.raw。

CREATE TABLE IF NOT EXISTS gateway_instance (
  gateway_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  name TEXT NOT NULL,
  protocol TEXT NOT NULL CHECK (protocol IN ('MQTT', 'HTTP', 'TCP', 'SIP', 'MODBUS', 'OPC_UA')),
  status TEXT NOT NULL DEFAULT 'STOPPED'
    CHECK (status IN ('STOPPED', 'STARTING', 'RUNNING', 'DEGRADED', 'FAILED')),
  config JSONB NOT NULL DEFAULT '{}'::jsonb,
  description TEXT NOT NULL DEFAULT '',
  last_error TEXT,
  last_started_at TIMESTAMPTZ,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, name)
);

CREATE INDEX IF NOT EXISTS idx_gateway_instance_tenant
  ON gateway_instance (tenant_id, created_at DESC, gateway_id DESC);
CREATE INDEX IF NOT EXISTS idx_gateway_instance_protocol
  ON gateway_instance (tenant_id, protocol, status);

CREATE TABLE IF NOT EXISTS gateway_connection (
  connection_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  gateway_id UUID NOT NULL REFERENCES gateway_instance (gateway_id) ON DELETE CASCADE,
  device_id UUID,
  device_key TEXT NOT NULL DEFAULT '',
  state TEXT NOT NULL DEFAULT 'CONNECTED'
    CHECK (state IN ('CONNECTED', 'DEGRADED', 'DISCONNECTED')),
  remote_addr TEXT NOT NULL DEFAULT '',
  session_id TEXT NOT NULL DEFAULT '',
  connected_at TIMESTAMPTZ,
  last_seen_at TIMESTAMPTZ,
  metrics JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (gateway_id, device_key)
);

CREATE INDEX IF NOT EXISTS idx_gateway_connection_tenant
  ON gateway_connection (tenant_id, gateway_id, last_seen_at DESC);

CREATE TABLE IF NOT EXISTS gateway_point_mapping (
  point_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  gateway_id UUID NOT NULL REFERENCES gateway_instance (gateway_id) ON DELETE CASCADE,
  device_id UUID,
  device_key TEXT NOT NULL DEFAULT '',
  protocol TEXT NOT NULL,
  source TEXT NOT NULL,
  target TEXT NOT NULL,
  data_type TEXT NOT NULL DEFAULT 'float',
  scale NUMERIC NOT NULL DEFAULT 1,
  "offset" NUMERIC NOT NULL DEFAULT 0,
  unit TEXT,
  enum_map JSONB NOT NULL DEFAULT '{}'::jsonb,
  writable BOOLEAN NOT NULL DEFAULT FALSE,
  metadata JSONB NOT NULL DEFAULT '{}'::jsonb,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (gateway_id, device_key, source, target)
);

CREATE INDEX IF NOT EXISTS idx_gateway_point_mapping_gateway
  ON gateway_point_mapping (tenant_id, gateway_id, source);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE gateway_instance IS '南向协议网关实例：连接配置、运行状态与最近错误';
COMMENT ON COLUMN gateway_instance.gateway_id IS '网关实例唯一标识（UUIDv7）';
COMMENT ON COLUMN gateway_instance.tenant_id IS '所属租户';
COMMENT ON COLUMN gateway_instance.name IS '租户内唯一网关名称';
COMMENT ON COLUMN gateway_instance.protocol IS '协议类型：MQTT / HTTP / TCP / SIP(GB28181) / MODBUS / OPC_UA';
COMMENT ON COLUMN gateway_instance.status IS '运行状态：STOPPED/STARTING/RUNNING/DEGRADED/FAILED';
COMMENT ON COLUMN gateway_instance.config IS '协议配置（host/port/tls/topic 等）；敏感字段只允许引用 secret，不得明文落库';
COMMENT ON COLUMN gateway_instance.description IS '网关说明';
COMMENT ON COLUMN gateway_instance.last_error IS '最近一次启动/运行错误';
COMMENT ON COLUMN gateway_instance.last_started_at IS '最近一次成功启动时间';
COMMENT ON COLUMN gateway_instance.created_at IS '创建时间';
COMMENT ON COLUMN gateway_instance.updated_at IS '最后更新时间';

COMMENT ON TABLE gateway_connection IS '网关与设备的连接/会话登记，用于健康与在线状态统计';
COMMENT ON COLUMN gateway_connection.connection_id IS '连接记录唯一标识（UUIDv7）';
COMMENT ON COLUMN gateway_connection.tenant_id IS '所属租户';
COMMENT ON COLUMN gateway_connection.gateway_id IS '所属网关实例';
COMMENT ON COLUMN gateway_connection.device_id IS '关联设备（未登记设备时为空）';
COMMENT ON COLUMN gateway_connection.device_key IS '设备业务键（MQTT Topic / TCP 注册帧 / SIP 用户标识）';
COMMENT ON COLUMN gateway_connection.state IS '连接状态：CONNECTED/DEGRADED/DISCONNECTED';
COMMENT ON COLUMN gateway_connection.remote_addr IS '远端地址 ip:port';
COMMENT ON COLUMN gateway_connection.session_id IS '协议会话标识（MQTT clientId / TCP session / SIP Call-ID）';
COMMENT ON COLUMN gateway_connection.connected_at IS '建立连接时间';
COMMENT ON COLUMN gateway_connection.last_seen_at IS '最近一次收到上行时间';
COMMENT ON COLUMN gateway_connection.metrics IS '连接级指标快照（最近事件类型等）';
COMMENT ON COLUMN gateway_connection.created_at IS '创建时间';
COMMENT ON COLUMN gateway_connection.updated_at IS '最后更新时间';

COMMENT ON TABLE gateway_point_mapping IS '协议地址到标准模型属性的点位映射（量纲/枚举/可写）';
COMMENT ON COLUMN gateway_point_mapping.point_id IS '点位映射唯一标识（UUIDv7）';
COMMENT ON COLUMN gateway_point_mapping.tenant_id IS '所属租户';
COMMENT ON COLUMN gateway_point_mapping.gateway_id IS '所属网关实例';
COMMENT ON COLUMN gateway_point_mapping.device_id IS '绑定设备（可选，空表示网关级默认映射）';
COMMENT ON COLUMN gateway_point_mapping.device_key IS '绑定设备业务键（空表示网关级默认映射）';
COMMENT ON COLUMN gateway_point_mapping.protocol IS '协议类型（创建时从网关实例继承）';
COMMENT ON COLUMN gateway_point_mapping.source IS '协议侧地址：JSON 路径 / Modbus 寄存器 / OPC UA NodeId / SIP 字段';
COMMENT ON COLUMN gateway_point_mapping.target IS '标准模型属性名';
COMMENT ON COLUMN gateway_point_mapping.data_type IS '目标数据类型：float/int/bool/string/enum';
COMMENT ON COLUMN gateway_point_mapping.scale IS '线性缩放系数（value * scale + offset）';
COMMENT ON COLUMN gateway_point_mapping."offset" IS '线性偏移量';
COMMENT ON COLUMN gateway_point_mapping.unit IS '工程单位';
COMMENT ON COLUMN gateway_point_mapping.enum_map IS '枚举映射：原始值 → 标准枚举文本';
COMMENT ON COLUMN gateway_point_mapping.writable IS '是否允许下行写入';
COMMENT ON COLUMN gateway_point_mapping.metadata IS '协议扩展元数据（registerType/count/wordOrder 等）';
COMMENT ON COLUMN gateway_point_mapping.created_at IS '创建时间';
COMMENT ON COLUMN gateway_point_mapping.updated_at IS '最后更新时间';

-- Citus 分布建议（在启用 Citus 的环境执行）：
-- SELECT create_distributed_table('gateway_instance', 'tenant_id');
-- SELECT create_distributed_table('gateway_connection', 'tenant_id');
-- SELECT create_distributed_table('gateway_point_mapping', 'tenant_id');
