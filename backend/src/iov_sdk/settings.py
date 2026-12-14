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
    # 进程启动级默认值：未在 Redis 中写入运行时开关时使用；运行时可通过管理接口覆盖。
    run_consumers: bool = False
    run_background_tasks: bool = True
    # 原始报文消费（《05》§1.8/§1.10）
    # 租户策略进程内缓存时长；管理接口写入后会立即失效。
    raw_policy_cache_s: int = 30
    # 原始报文对象存储去重标记与 raw_ingested 幂等标记的保留时长。
    raw_store_marker_ttl_s: int = 7 * 24 * 3600
    # 消费者异常退出后的重启退避。
    raw_consumer_restart_backoff_s: float = 1.0
    raw_consumer_restart_backoff_max_s: float = 30.0
    # 南向协议网关运行时开关（《04》§3.6、《05》§1.2）；默认关闭，避免无 Broker/设备时误连
    run_gateways: bool = False
    gateway_connect_timeout_s: float = 5.0
    gateway_poll_interval_s: float = 5.0
    gateway_tcp_max_frame_bytes: int = 1_048_576
    gateway_http_max_body_bytes: int = 1_048_576
    gateway_reconnect_jitter_s: int = 5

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

    # 北向 AK/SK 凭证生命周期（《05》§1.18）
    # 未显式指定有效期时使用默认天数；签发/轮换都受最大天数约束。
    credential_default_expiry_days: int = 365
    credential_max_expiry_days: int = 3650
    # 轮换后旧 SK 的宽限期（秒）；期间新旧 AK/SK 同时可用。
    credential_rotation_grace_s: int = 24 * 3600

    # 设备证书与 mTLS（《05》§1.18、§5.3）
    # CA 可通过 PEM 直接注入或通过文件路径挂载；二者都必须提供。
    device_ca_cert_pem: str = ""
    device_ca_key_pem: str = ""
    device_ca_cert_file: str = ""
    device_ca_key_file: str = ""
    device_cert_default_validity_days: int = 365
    device_cert_max_validity_days: int = 3650
    # deny list 条目保留时长；应覆盖证书剩余有效期，默认 30 天
    device_cert_deny_ttl_s: int = 30 * 24 * 3600
    # 入口代理转发的客户端证书头（默认 Nginx $ssl_client_escaped_cert）
    device_mtls_cert_header: str = "x-client-cert"

    # 设备直连接入（HTTP/MQTT 直报，不经边缘代理）
    ingest_max_body_bytes: int = 1024 * 1024
    ingest_max_batch: int = 100
    # 单设备每秒消息数上限；设备 labels.ingestQps 可覆盖
    ingest_device_qps: int = 100
    # eventId 幂等窗口，需覆盖客户端最大重试时长
    ingest_dedupe_ttl_s: int = 86400
    # 设备时间允许超前服务端的上限，超出按非法报文拒绝
    ingest_max_clock_skew_s: int = 300
    # EMQX 调用内部鉴权钩子时的共享令牌；为空表示仅依赖集群内网隔离
    ingest_internal_token: str = ""
    # MQTT 桥接（EMQX Broker → iov.raw）
    mqtt_enabled: bool = False
    mqtt_host: str = ""
    mqtt_port: int = 1883
    mqtt_client_id: str = "iov-ingest-bridge"
    mqtt_topic_prefix: str = "v1"
    mqtt_qos: int = 1
    mqtt_bridge_username: str = "iov-ingest-bridge"
    # 桥接消费者自身登录 EMQX 的密码；生产必须由 KMS/Vault 注入
    mqtt_bridge_password: str = ""
    # 桥接消费者本地队列长度，满时进入背压并丢弃（计数暴露在 /v1/ingest/stats）
    ingest_mqtt_queue_size: int = 10000

    # 北向订阅 MQTT 投递：连接业务侧 Broker；target.broker 未显式配置时使用这里的默认值。
    # host 为空表示必须由订阅 target.broker.host 提供，否则投递失败并落 event_dlq。
    northbound_mqtt_host: str = ""
    northbound_mqtt_port: int = 1883
    northbound_mqtt_client_id: str = "iov-northbound"
    northbound_mqtt_username: str = ""
    # 生产必须由 KMS/Vault 注入；订阅也可通过 target.broker.passwordEnv 引用环境变量
    northbound_mqtt_password: str = ""
    northbound_mqtt_qos: int = 1
    northbound_mqtt_keepalive_s: int = 30
    northbound_mqtt_connect_timeout_s: float = 5.0
    northbound_mqtt_publish_timeout_s: float = 5.0
    northbound_mqtt_reconnect_min_delay_s: int = 1
    northbound_mqtt_reconnect_max_delay_s: int = 30
    # 单次分发失败后的最大尝试次数与指数退避基数；MQTT 与 Webhook 目标统一语义
    northbound_mqtt_max_attempts: int = 3
    northbound_mqtt_retry_backoff_s: float = 0.5
    # TLS 使用文件路径（挂载进 backend 容器）；订阅 target.broker.tls 可覆盖
    northbound_mqtt_tls_ca_file: str = ""
    northbound_mqtt_tls_cert_file: str = ""
    northbound_mqtt_tls_key_file: str = ""
    northbound_mqtt_tls_insecure: bool = False

    # 北向 Webhook 投递：失败重试与超时；语义与 MQTT 目标一致
    northbound_webhook_timeout_s: float = 5.0
    northbound_webhook_max_attempts: int = 3
    northbound_webhook_retry_backoff_s: float = 0.5
    # 单次批量重放的最大 DLQ 条目数
    northbound_dlq_replay_batch_limit: int = 100

    # 北向实时通道（WebSocket / SSE / gRPC）：复用订阅 filter 语义与标准事件 envelope。
    # 单进程内事件总线；多副本部署需按租户/连接做粘性路由。
    northbound_stream_heartbeat_s: float = 15.0
    northbound_stream_queue_size: int = 1000
    # 单连接每秒最多下发事件数；0 表示不限制。超出按背压丢弃并计数。
    northbound_stream_max_events_per_s: int = 100
    # 全局及单租户最大并发实时连接数；超出返回 TENANT_QUOTA_EXCEEDED / SCALE_BACKPRESSURE。
    northbound_stream_max_connections: int = 10_000
    northbound_stream_max_connections_per_tenant: int = 1_000
    # SSE Last-Event-ID 断线续传使用的内存环形缓冲条数；0 表示关闭续传。
    northbound_stream_replay_buffer: int = 256
    # SSE 建议客户端重连间隔（毫秒），写入 retry: 字段。
    northbound_stream_retry_ms: int = 3000
    # gRPC 服务端入口；与 HTTP 端口分离，默认关闭以避免未部署时占用端口。
    northbound_grpc_enabled: bool = False
    northbound_grpc_host: str = "0.0.0.0"
    northbound_grpc_port: int = 9090
    northbound_grpc_max_connections: int = 10_000
    northbound_grpc_shutdown_grace_s: float = 5.0

    # 北向入站 Webhook：业务系统反向推送。回调配置的密钥由业务系统注册后加密存储，
    # 平台按 HMAC-SHA256 + 时间戳 + nonce 校验，并按幂等键持久化投递结果。
    # 单次入站报文上限；超限返回 INBOUND_PAYLOAD_TOO_LARGE。
    inbound_webhook_max_body_bytes: int = 1_048_576
    # 回调配置未显式指定时间窗时使用的默认偏差（秒），也是允许配置的上限。
    inbound_webhook_clock_skew_s: int = 300
    # nonce 防重放键在 Redis 的保留时长；需不小于允许的时间窗。
    inbound_webhook_nonce_ttl_s: int = 300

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

    # 告警运营：Webhook 通道（为空时告警仍会走事件/告警通道落库与订阅分发）
    alert_webhook_url: str = ""
    alert_webhook_secret: str = ""
    alert_timeout_s: float = 5.0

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

    # 驱动运行时 / SDK 沙箱（《05》§1.2/§1.3、FR-20~24）
    # 生产使用 docker 后端；process 仅用于本地联调/CI（无 Docker daemon 时），
    # 仍执行 CPU/内存/句柄/线程配额与 IPC 隔离，但不提供内核级网络/文件隔离。
    driver_runtime_enabled: bool = True
    driver_runtime_backend: Literal["docker", "process"] = "docker"
    driver_runtime_docker_socket: str = "/var/run/docker.sock"
    driver_runtime_process_root: str = ""
    driver_runtime_ipc_dir: str = "/var/run/iov-sdk/drivers"
    # Docker 后端需要把宿主机目录绑定进驱动容器；留空时与 ipc_dir 相同。
    driver_runtime_ipc_host_dir: str = ""
    driver_runtime_log_dir: str = "/var/log/iov-sdk/drivers"
    driver_runtime_state_dir: str = "/var/lib/iov-sdk/drivers"
    driver_runtime_pull_policy: Literal["always", "if_not_present", "never"] = "always"
    driver_max_instances_per_cell: int = 100

    # OCI Registry
    driver_oci_verify: bool = True
    driver_oci_insecure_registries: str = ""
    driver_oci_registry_username: str = ""
    driver_oci_registry_password: str = ""
    driver_oci_timeout_s: float = 60.0

    # 健康采集与崩溃熔断
    driver_health_interval_s: float = 15.0
    driver_health_timeout_s: float = 5.0
    driver_health_failure_threshold: int = 3
    driver_start_timeout_s: float = 60.0
    driver_restart_threshold: int = 5
    driver_circuit_open_s: float = 30.0
    driver_circuit_recovery_s: float = 60.0
    driver_restart_backoff_min_s: float = 0.5
    driver_restart_backoff_max_s: float = 30.0
    driver_restart_jitter_s: float = 0.5
    driver_container_readonly_rootfs: bool = True
    driver_container_tmpfs_mib: int = 64
    # 周期采集：驱动实例按 collection_interval 调用 collect；0 表示关闭。
    driver_collection_interval_s: float = 30.0
    driver_collection_batch: int = 100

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
    # 设备回执允许的时钟偏差；deviceTs 超前超过该值拒绝，避免未来时间污染状态
    command_reply_clock_skew_s: int = 300
    heartbeat_default_interval_s: int = 60
    data_query_timeout_s: int = 30
    query_router_concurrency: int = 17
    query_router_cell_timeout_s: int = 4
    export_max_rows: int = 1_000_000
    edge_spool_max_days: int = 7
    edge_spool_max_disk_ratio: float = 0.2
    # 边缘代理本地 spool 目录；留空时使用系统临时目录下的 iov-edge。
    edge_spool_dir: str = ""
    # 设备时钟偏差告警阈值（秒）；设备时间与服务端时间差超过该值产生 clock_skew 告警。
    edge_clock_skew_alarm_s: int = 300
    # 本地阈值告警上报后的去重窗口（秒）。
    edge_alarm_dedupe_window_s: int = 300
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
        if not ((self.device_ca_cert_pem or self.device_ca_cert_file) and
                (self.device_ca_key_pem or self.device_ca_key_file)):
            missing.append("device_ca_cert_pem|device_ca_cert_file")
            missing.append("device_ca_key_pem|device_ca_key_file")
        if not self.cell_id:
            missing.append("cell_id")
        if not self.region:
            missing.append("region")
        if self.mqtt_enabled:
            if not self.mqtt_host:
                missing.append("mqtt_host")
            if not self.mqtt_bridge_password:
                missing.append("mqtt_bridge_password")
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
