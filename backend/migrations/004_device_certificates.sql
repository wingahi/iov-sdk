-- IOV-SDK PostgreSQL 迁移 004：设备证书生命周期与 mTLS 凭证
-- 对应《05-详细设计》§1.1 device_identity、§1.18 iam-service、§5.3 R-03 鉴权本地化。
-- 证书私钥不落库；仅保存证书 PEM、指纹、序列号与生命周期状态。

CREATE TABLE IF NOT EXISTS device_certificate (
  cert_id UUID PRIMARY KEY,
  tenant_id UUID NOT NULL,
  device_id UUID NOT NULL,
  serial_number TEXT NOT NULL,
  fingerprint_sha256 TEXT NOT NULL,
  subject_cn TEXT NOT NULL,
  cert_pem TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'ROTATING', 'REVOKED', 'EXPIRED')),
  not_before TIMESTAMPTZ NOT NULL,
  not_after TIMESTAMPTZ NOT NULL,
  retained_until TIMESTAMPTZ,
  replaced_by UUID,
  issued_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  revoked_at TIMESTAMPTZ,
  revoke_reason TEXT,
  created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (tenant_id, serial_number),
  UNIQUE (tenant_id, fingerprint_sha256)
);

CREATE INDEX IF NOT EXISTS idx_device_certificate_device
  ON device_certificate (tenant_id, device_id, issued_at DESC, cert_id DESC);
CREATE INDEX IF NOT EXISTS idx_device_certificate_status
  ON device_certificate (tenant_id, status, not_after);

ALTER TABLE device_identity ADD COLUMN IF NOT EXISTS cert_serial TEXT;
ALTER TABLE device_identity ADD COLUMN IF NOT EXISTS cert_not_after TIMESTAMPTZ;

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON TABLE device_certificate IS '设备证书：一机一证签发、轮换双信任与吊销记录（私钥不落库）';
COMMENT ON COLUMN device_certificate.cert_id IS '证书记录唯一标识（UUIDv7）';
COMMENT ON COLUMN device_certificate.tenant_id IS '所属租户';
COMMENT ON COLUMN device_certificate.device_id IS '所属设备';
COMMENT ON COLUMN device_certificate.serial_number IS 'X.509 证书序列号（十进制字符串，CA 内唯一）';
COMMENT ON COLUMN device_certificate.fingerprint_sha256 IS '证书 DER 的 SHA-256 指纹（小写十六进制，无分隔符）';
COMMENT ON COLUMN device_certificate.subject_cn IS '证书主题 Common Name（device:<deviceId>）';
COMMENT ON COLUMN device_certificate.cert_pem IS '证书 PEM（公开信息，不含私钥）';
COMMENT ON COLUMN device_certificate.status IS '证书状态：ACTIVE 生效 / ROTATING 轮换双信任 / REVOKED 已吊销 / EXPIRED 已过期';
COMMENT ON COLUMN device_certificate.not_before IS '证书生效时间';
COMMENT ON COLUMN device_certificate.not_after IS '证书到期时间';
COMMENT ON COLUMN device_certificate.retained_until IS '轮换后旧证书保留信任截止时间（双信任窗口）';
COMMENT ON COLUMN device_certificate.replaced_by IS '轮换后接替的新证书 ID';
COMMENT ON COLUMN device_certificate.issued_at IS '签发时间';
COMMENT ON COLUMN device_certificate.revoked_at IS '吊销时间';
COMMENT ON COLUMN device_certificate.revoke_reason IS '吊销原因';
COMMENT ON COLUMN device_certificate.created_at IS '创建时间';
COMMENT ON COLUMN device_certificate.updated_at IS '最后更新时间';

COMMENT ON COLUMN device_identity.cert_serial IS '当前生效证书序列号';
COMMENT ON COLUMN device_identity.cert_not_after IS '当前生效证书到期时间';

-- Citus 分布建议（在启用 Citus 的环境执行）：
-- SELECT create_distributed_table('device_certificate', 'tenant_id');
