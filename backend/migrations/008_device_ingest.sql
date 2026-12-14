-- 设备直连接入（平台直收）配套索引与约束
-- 对应《05-详细设计》§2.1、§4.4：设备不经边缘代理直接向平台上报时，
-- 需要按 device_key 快速解析设备身份，并按 device_id 反查凭据与设备类型。

CREATE INDEX IF NOT EXISTS idx_device_key_lookup ON device (device_key);
CREATE INDEX IF NOT EXISTS idx_device_identity_device ON device_identity (device_id);

COMMENT ON INDEX idx_device_key_lookup IS '设备直连接入：按 device_key 解析设备身份（HTTP/MQTT 鉴权）';
COMMENT ON INDEX idx_device_identity_device IS '设备直连接入：按 device_id 反查设备凭据记录';
