"""Prometheus 指标（《05》附录 B）。基数控制：不按 deviceId 打标签。"""

from __future__ import annotations

from prometheus_client import Counter, Gauge, Histogram, generate_latest


class Metrics:
    def __init__(self) -> None:
        self.degrade_level = Gauge("degrade_level", "当前降级等级 L0=0..L3=3")
        self.dep_circuit_state = Gauge("dep_circuit_state", "依赖熔断状态 0=CLOSED 1=HALF_OPEN 2=OPEN", ["dep"])
        self.routing_table_version = Gauge("routing_table_version", "路由表版本")
        self.routing_cache_age_s = Gauge("routing_cache_age_s", "路由缓存陈旧时长")
        self.route_redirect_total = Counter("route_redirect_total", "连接重定向次数", ["protocol"])
        self.auth_local_hit_total = Counter("auth_local_hit_total", "本地鉴权命中")
        self.auth_grace_admit_total = Counter("auth_grace_admit_total", "宽限期放行")
        self.auth_denied_total = Counter("auth_denied_total", "鉴权拒绝", ["reason"])
        self.cell_state = Gauge("cell_state", "Cell 状态", ["cell", "state"])
        self.cell_failover_duration_s = Histogram("cell_failover_duration_s", "Cell 接管耗时")
        self.reconnect_rate = Gauge("reconnect_rate", "重连速率")
        self.ch_query_partial_total = Counter("ch_query_partial_total", "跨 Cell 部分结果次数")
        self.spool_usage_ratio = Gauge("spool_usage_ratio", "接入 spool 水位", ["scope"])
        self.export_task_total = Counter("export_task_total", "导出任务状态", ["state"])
        self.auth_crl_age_s = Gauge("auth_crl_age_s", "CRL 陈旧时长")
        self.dlq_total = Counter("dlq_total", "死信数量", ["reason"])
        self.mapping_failure_total = Counter("mapping_failure_total", "映射失败")
        self.mapping_pending_governance_total = Counter(
            "mapping_pending_governance_total", "待治理码数量"
        )
        self.command_late_reply_total = Counter("command_late_reply_total", "迟到回执数量")
        self.audit_chain_verify_failure_total = Counter(
            "audit_chain_verify_failure_total", "审计哈希链校验失败"
        )
        self.connection_route_total = Counter("connection_route_total", "连接寻址结果", ["result"])
        self.masking_hit_total = Counter("masking_hit_total", "脱敏命中", ["level"])
        self.audit_append_total = Counter("audit_append_total", "审计追加")
        self.standby_capacity_ratio = Gauge("standby_capacity_ratio", "备用 Cell 容量余量", ["cell"])
        self.version_cache_age_s = Gauge("version_cache_age_s", "版本缓存陈旧", ["kind"])
        self.driver_instance_state = Gauge(
            "driver_instance_state", "驱动实例状态（1 表示当前状态）", ["driver", "state"]
        )
        self.driver_circuit_state = Gauge(
            "driver_circuit_state", "驱动熔断状态 0=CLOSED 1=HALF_OPEN 2=OPEN", ["driver"]
        )
        self.driver_health_cpu_percent = Gauge(
            "driver_health_cpu_percent", "驱动实例 CPU 使用率", ["driver"]
        )
        self.driver_health_memory_mb = Gauge(
            "driver_health_memory_mb", "驱动实例内存使用", ["driver"]
        )
        self.driver_health_total = Counter(
            "driver_health_total", "驱动健康采集次数", ["driver", "state"]
        )
        self.driver_restart_total = Counter("driver_restart_total", "驱动自动拉起次数", ["driver"])
        self.driver_collection_total = Counter(
            "driver_collection_total", "驱动周期采集结果", ["driver", "result"]
        )
        # 原始报文消费（《05》§1.8/§1.10）
        self.raw_consumer_running = Gauge(
            "raw_consumer_running", "原始报文消费者任务存活 1=是"
        )
        self.raw_consumer_ready = Gauge(
            "raw_consumer_ready", "原始报文消费者已完成分区分配 1=就绪"
        )
        self.raw_consumer_lag = Gauge("raw_consumer_lag", "iov.raw 消费积压消息数")
        self.raw_consumer_processed_total = Counter(
            "raw_consumer_processed_total", "已归一为标准事件的原始报文数"
        )
        self.raw_consumer_failed_total = Counter(
            "raw_consumer_failed_total", "原始报文消费失败数", ["reason"]
        )
        self.raw_consumer_skipped_total = Counter(
            "raw_consumer_skipped_total", "按租户策略跳过的原始报文数", ["mode"]
        )
        self.raw_consumer_processing_rate = Gauge(
            "raw_consumer_processing_rate", "原始报文消费速率（条/秒）"
        )
        self.raw_consumer_error_ratio = Gauge(
            "raw_consumer_error_ratio", "原始报文消费错误率"
        )
        self.raw_store_total = Counter(
            "raw_store_total", "原始报文对象存储写入结果", ["result"]
        )
        self.raw_ingested_total = Counter(
            "raw_ingested_total", "raw_ingested 事件产生次数"
        )

    def observe_late_reply(self) -> None:
        self.command_late_reply_total.inc()

    def observe_masking(self, hits: dict[str, int]) -> None:
        for level, count in hits.items():
            if count:
                self.masking_hit_total.labels(level=level).inc(count)

    def observe_dlq(self, reason: str) -> None:
        self.dlq_total.labels(reason=reason).inc()

    def observe_degrade(self, level: str) -> None:
        self.degrade_level.set({"L0": 0, "L1": 1, "L2": 2, "L3": 3}.get(level, 0))

    def set_circuit(self, dep: str, state: int) -> None:
        self.dep_circuit_state.labels(dep=dep).set(state)

    def set_driver_instance_state(self, driver: str, state: str) -> None:
        for candidate in (
            "STARTING",
            "RUNNING",
            "DEGRADED",
            "RESTARTING",
            "OPEN",
            "STOPPED",
            "FAILED",
        ):
            self.driver_instance_state.labels(driver=driver, state=candidate).set(
                1 if candidate == state else 0
            )

    def set_driver_circuit(self, driver: str, state: int) -> None:
        self.driver_circuit_state.labels(driver=driver).set(state)

    def observe_driver_health(
        self, driver: str, state: str, cpu_percent: float, memory_mb: float
    ) -> None:
        self.driver_health_total.labels(driver=driver, state=state).inc()
        self.driver_health_cpu_percent.labels(driver=driver).set(cpu_percent)
        self.driver_health_memory_mb.labels(driver=driver).set(memory_mb)

    def observe_driver_restart(self, driver: str) -> None:
        self.driver_restart_total.labels(driver=driver).inc()

    def observe_driver_collection(self, driver: str, result: str) -> None:
        self.driver_collection_total.labels(driver=driver, result=result).inc()

    # ------------------------------------------------------- raw consumption
    def observe_raw_processed(self) -> None:
        self.raw_consumer_processed_total.inc()

    def observe_raw_failed(self, reason: str) -> None:
        self.raw_consumer_failed_total.labels(reason=reason).inc()

    def observe_raw_skipped(self, mode: str) -> None:
        self.raw_consumer_skipped_total.labels(mode=mode).inc()

    def observe_raw_stored(self, ok: bool) -> None:
        self.raw_store_total.labels(result="stored" if ok else "failed").inc()

    def observe_raw_ingested(self) -> None:
        self.raw_ingested_total.inc()

    def update_raw_consumer(
        self,
        *,
        running: bool,
        ready: bool,
        lag: int,
        rate: float,
        error_ratio: float,
    ) -> None:
        self.raw_consumer_running.set(1 if running else 0)
        self.raw_consumer_ready.set(1 if ready else 0)
        self.raw_consumer_lag.set(max(0, int(lag)))
        self.raw_consumer_processing_rate.set(max(0.0, float(rate)))
        self.raw_consumer_error_ratio.set(max(0.0, min(1.0, float(error_ratio))))


METRICS = Metrics()


def render_metrics() -> bytes:
    return generate_latest()
