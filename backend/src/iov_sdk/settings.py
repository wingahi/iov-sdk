"""平台核心配置。

配置项与《05-详细设计》附录 A 对齐；连接信息通过环境变量注入，前缀 ``IOV_``。
不在代码中提供任何默认凭据或降级开关的去默认值，缺失时显式失败。
"""

from __future__ import annotations

from functools import lru_cache
from typing import Literal

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="IOV_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        case_sensitive=False,
    )

    # 运行环境
    environment: Literal["dev", "test", "staging", "prod"] = "dev"
    log_level: str = "INFO"
    platform_version: str = "4.2.0"
    region: str = ""
    cell_id: str = ""
    cell_endpoint: str = ""
    strict_startup: bool = True
    run_consumers: bool = False
    run_background_tasks: bool = True

    # 路由（附录 A routing）
    routing_table_pull_interval_s: int = 30
    routing_max_staleness_s: int = 300
    routing_last_known_ttl_s: int = 86400

    # 连接寻址（附录 A connection_addressing）
    reconnect_jitter_min_s: int = 0
    reconnect_jitter_max_s: int = 300
    admission_per_cluster_per_s: int = 1300

    # 鉴权（附录 A auth）
    jwks_ttl_s: int = 300
    jwt_clock_skew_s: int = 60
    auth_grace_s: int = 900
    crl_max_age_s: int = 3600
    deny_list_sync_s: int = 30
    cert_rotation_overlap_h: int = 24

    # Cell 接管（附录 A cell_failover）
    cell_suspect_after_missed_heartbeats: int = 3
    cell_failed_after_s: int = 30
    cell_metadata_restore_deadline_s: int = 60
    cell_route_switch_deadline_s: int = 30
    cell_verify_deadline_s: int = 120
    cell_end_to_end_rto_s: int = 1800
    cell_critical_tenant_rto_s: int = 900

    # 副本（附录 A replication）
    redpanda_rf: int = 3
    redpanda_min_isr: int = 2
    clickhouse_replicas: int = 3
    clickhouse_headroom: int = 2
    citus_sync_standby: int = 2
    citus_sync_quorum: str = "ANY 1"
    redis_master_replicas: int = 3

    # 容量（附录 A capacity）
    peak_connection_factor: float = 1.2
    peak_message_factor: int = 3
    compress_ratio: int = 5
    redpanda_retention_h: int = 24
    ch_rows_per_node: int = 200_000
    emqx_per_node: int = 500_000

    # 保留（附录 A retention）
    raw_days: int = 30
    telemetry_hot_days: int = 30
    telemetry_warm_days: int = 90
    telemetry_cold_years: int = 1
    alarm_cold_years: int = 3
    aggregate_cold_years: int = 3
    audit_worm_years: int = 3
    config_backup_days: int = 30

    # 区域自治
    region_autonomy_on_partition: bool = True
    region_replication_lag_alert_s: int = 60
    region_reconcile_batch: int = 10_000

    # 基础设施
    database_dsn: str = ""
    database_pool_min: int = 2
    database_pool_max: int = 20
    redis_url: str = ""
    kafka_brokers: str = ""
    kafka_client_id: str = "iov-sdk"
    clickhouse_url: str = ""
    clickhouse_database: str = "iov"
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    s3_endpoint: str = ""
    # 预签名下载链接使用的对外地址（浏览器可达）；留空时回退 s3_endpoint
    s3_public_endpoint: str = ""
    s3_region: str = "us-east-1"
    s3_access_key: str = ""
    s3_secret_key: str = ""
    s3_bucket_raw: str = ""
    s3_bucket_archive: str = ""
    s3_bucket_worm: str = ""
    driver_egress_network: str = ""

    # 身份与签名
    jwt_issuer: str = ""
    jwt_audience: str = ""
    jwt_jwks_url: str = ""
    jwt_public_key_pem: str = ""
    jwt_hs256_secret: str = ""
    jwt_algorithm: str = "RS256"
    # 验签模式：auto（按 token alg 兼容 HS256/PEM/JWKS）、hs256、jwks
    jwt_verify_mode: Literal["auto", "hs256", "jwks"] = "auto"
    jwt_allowed_algorithms: str = "HS256,RS256,ES256"
    # JWKS 取不到 key 时：fail_closed 直接拒绝；use_stale 在陈旧窗口内复用缓存
    jwks_failure_policy: Literal["fail_closed", "use_stale"] = "fail_closed"
    jwks_stale_ttl_s: int = 3600
    jwks_timeout_s: float = 5.0
    auth_internal_token: str = ""
    audit_hmac_key: str = ""
    config_signing_key: str = ""
    driver_signing_key: str = ""

    # 业务参数
    command_offline_policy: Literal["queue", "reject"] = "queue"
    command_idempotency_ttl_days: int = 7
    command_queue_ttl_s: int = 3600
    command_max_attempts: int = 5
    command_timeout_s: int = 10
    heartbeat_default_interval_s: int = 60
    data_query_timeout_s: int = 30
    query_router_concurrency: int = 17
    query_router_cell_timeout_s: int = 4
    export_max_rows: int = 1_000_000
    edge_spool_max_days: int = 7
    edge_spool_max_disk_ratio: float = 0.2
    outbox_dispatch_interval_s: int = 5
    timeout_scan_interval_s: int = 10
    background_task_batch: int = 100

    # 配额
    default_device_quota: int = 1_000
    default_connection_quota: int = 1_200
    default_qps_quota: int = 1_000
    default_storage_quota_bytes: int = 50 * 1024 * 1024 * 1024
    default_command_quota: int = 10_000

    def missing(self) -> list[str]:
        required = {
            "database_dsn": self.database_dsn,
            "redis_url": self.redis_url,
            "kafka_brokers": self.kafka_brokers,
            "clickhouse_url": self.clickhouse_url,
            "s3_endpoint": self.s3_endpoint,
            "s3_access_key": self.s3_access_key,
            "s3_secret_key": self.s3_secret_key,
            "s3_bucket_raw": self.s3_bucket_raw,
            "s3_bucket_archive": self.s3_bucket_archive,
            "s3_bucket_worm": self.s3_bucket_worm,
            "audit_hmac_key": self.audit_hmac_key,
            "config_signing_key": self.config_signing_key,
            "driver_signing_key": self.driver_signing_key,
        }
        missing = [name for name, value in required.items() if not value]
        if not (self.jwt_jwks_url or self.jwt_public_key_pem or self.jwt_hs256_secret):
            missing.append("jwt_jwks_url|jwt_public_key_pem|jwt_hs256_secret")
        if not self.cell_id:
            missing.append("cell_id")
        if not self.region:
            missing.append("region")
        return missing

    def validate_for_runtime(self) -> None:
        missing = self.missing()
        if missing and self.strict_startup:
            raise RuntimeError(
                "IOV-SDK 配置缺失，拒绝启动（无静默降级）：" + ", ".join(missing)
            )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    return Settings()
