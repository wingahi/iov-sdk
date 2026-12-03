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


METRICS = Metrics()


def render_metrics() -> bytes:
    return generate_latest()
