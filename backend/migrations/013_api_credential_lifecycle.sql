-- IOV-SDK PostgreSQL 迁移 013：北向 AK/SK 凭证生命周期
-- 对应《05-详细设计》§1.18 iam-service。
-- 在原有签发/吊销字段上补齐描述、有效期、停用与轮换状态；
-- 轮换时旧凭证保留到 expires_at（宽限期），到期后验签自动拒绝。

ALTER TABLE api_credential ADD COLUMN IF NOT EXISTS description TEXT;
ALTER TABLE api_credential ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;
ALTER TABLE api_credential ADD COLUMN IF NOT EXISTS disabled_at TIMESTAMPTZ;
ALTER TABLE api_credential ADD COLUMN IF NOT EXISTS rotated_at TIMESTAMPTZ;
ALTER TABLE api_credential ADD COLUMN IF NOT EXISTS replaced_by TEXT;

CREATE INDEX IF NOT EXISTS idx_api_credential_tenant
  ON api_credential (tenant_id, created_at DESC, access_key DESC);

-- =========================================================================
-- 表与字段注释（规范：新增表/字段必须在同一变更脚本内补充 COMMENT）
-- =========================================================================

COMMENT ON COLUMN api_credential.description IS '凭证用途描述（便于运营识别，不参与鉴权）';
COMMENT ON COLUMN api_credential.expires_at IS '凭证到期时间；轮换后的旧凭证在此时间前仍可验签（宽限期）';
COMMENT ON COLUMN api_credential.disabled_at IS '停用时间；非空时验签拒绝，启用后清空';
COMMENT ON COLUMN api_credential.rotated_at IS '轮换时间；非空表示该凭证已被新凭证接替';
COMMENT ON COLUMN api_credential.replaced_by IS '轮换后接替的新 Access Key';
