"""应用依赖容器：装配基础设施、仓储、服务与可靠性组件。"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any

from iov_sdk.infra import (
    ClickHouseClient,
    ObjectStore,
    Postgres,
    RedisStore,
    RedpandaProducer,
)
from iov_sdk.infra.repo import (
    ApiCredentialRepository,
    AuditRepository,
    CellRepository,
    CommandRepository,
    ConfigDeliveryRepository,
    ConfigVersionRepository,
    DeviceCertificateRepository,
    DeviceIngestRepository,
    DeviceRegistryRepository,
    DriverRepository,
    EdgeAgentRepository,
    EventDlqReplayRepository,
    ExportTaskRepository,
    GatewayRepository,
    InboundWebhookRepository,
    MappingRepository,
    MaskingPolicyRepository,
    ModelDefinitionRepository,
    PendingGovernanceRepository,
    ReplayTaskRepository,
    SubscriptionRepository,
    TenantConsumptionPolicyRepository,
    TenantRepository,
)
from iov_sdk.modules.command import CommandService
from iov_sdk.modules.config_service import ConfigService
from iov_sdk.modules.data import DataService, ExportService, QueryRouter
from iov_sdk.modules.driver import DriverRuntimeService, DriverService
from iov_sdk.modules.edge.service import EdgeService
from iov_sdk.modules.gateway import GatewayService
from iov_sdk.modules.iam import (
    AuditService,
    CertificateAuthority,
    CredentialService,
    DeviceAccessService,
    DeviceCertificateService,
    RequestAuthenticator,
    TokenVerifier,
)
from iov_sdk.modules.ingest import DeviceIngestService, MqttIngestBridge
from iov_sdk.modules.lifecycle import LifecycleService
from iov_sdk.modules.mapping import MappingService
from iov_sdk.modules.model_service import ModelService
from iov_sdk.modules.observability import AlertNotifier
from iov_sdk.modules.observability.metrics import METRICS
from iov_sdk.modules.registry import RegistryService
from iov_sdk.modules.stream import (
    ConsumerMonitor,
    EventService,
    NorthboundChannelHub,
    NorthboundGrpcServer,
    NorthboundMqttPublisher,
    RawConsumerController,
    StreamNormalizer,
    TenantConsumptionPolicyService,
)
from iov_sdk.modules.stream.inbound import InboundWebhookService
from iov_sdk.modules.tenant_service import TenantService
from iov_sdk.reliability import (
    ConnectionAddressing,
    DegradationManager,
    FailoverOrchestrator,
    RegionAutonomy,
    RoutingService,
)
from iov_sdk.reliability.failover import FailoverBudget
from iov_sdk.settings import Settings

logger = logging.getLogger("iov.container")


@dataclass
class Container:
    settings: Settings
    db: Postgres
    redis: RedisStore
    producer: RedpandaProducer
    clickhouse: ClickHouseClient
    store: ObjectStore

    registry_repo: DeviceRegistryRepository
    model_repo: ModelDefinitionRepository
    mapping_repo: MappingRepository
    pending_repo: PendingGovernanceRepository
    driver_repo: DriverRepository
    config_repo: ConfigVersionRepository
    config_delivery_repo: ConfigDeliveryRepository
    subscription_repo: SubscriptionRepository
    masking_repo: MaskingPolicyRepository
    cell_repo: CellRepository
    tenant_repo: TenantRepository
    credential_repo: ApiCredentialRepository
    command_repo: CommandRepository
    export_repo: ExportTaskRepository
    replay_repo: ReplayTaskRepository
    dlq_replay_repo: EventDlqReplayRepository
    audit_repo: AuditRepository
    cert_repo: DeviceCertificateRepository
    edge_repo: EdgeAgentRepository
    ingest_repo: DeviceIngestRepository
    gateway_repo: GatewayRepository
    inbound_webhook_repo: InboundWebhookRepository
    consumption_policy_repo: TenantConsumptionPolicyRepository

    routing: RoutingService
    degrade: DegradationManager
    failover: FailoverOrchestrator
    region: RegionAutonomy
    addressing: ConnectionAddressing

    tenants: TenantService
    lifecycle: LifecycleService
    registry: RegistryService
    models: ModelService
    mapping: MappingService
    driver: DriverService
    driver_runtime: DriverRuntimeService
    command: CommandService
    events: EventService
    northbound_mqtt: NorthboundMqttPublisher
    channel_hub: NorthboundChannelHub
    grpc_server: NorthboundGrpcServer | None
    normalizer: StreamNormalizer
    raw_policy: TenantConsumptionPolicyService
    raw_consumer: RawConsumerController
    data: DataService
    exports: ExportService
    config: ConfigService
    auth: RequestAuthenticator
    tokens: TokenVerifier
    credentials: CredentialService
    certificates: DeviceCertificateService
    device_access: DeviceAccessService
    edge: EdgeService
    ingest: DeviceIngestService
    mqtt_bridge: MqttIngestBridge
    gateways: GatewayService
    inbound_webhooks: InboundWebhookService
    audit: AuditService
    notifier: AlertNotifier

    _tasks: list[asyncio.Task[Any]] = field(default_factory=list)
    _stop: asyncio.Event = field(default_factory=asyncio.Event)

    # ------------------------------------------------------------- lifecycle
    async def startup(self) -> None:
        await self.db.connect()
        await self.redis.connect()
        await self.producer.start()
        await self.clickhouse.ping()
        await self.bootstrap_cell()
        await self.refresh_routing()
        await self.driver_runtime.startup()
        await self.audit.start()
        # CRL 更新时间必须由真实同步任务写入，启动时不得伪造“已刷新”。
        if self.settings.run_background_tasks:
            self.start_background()
        # 原始报文消费：运行时开关优先，未显式设置时回落到 IOV_RUN_CONSUMERS。
        await self.raw_consumer.restore()
        if self.settings.northbound_grpc_enabled:
            self.grpc_server = NorthboundGrpcServer(self.settings, self.auth, self.channel_hub)
            await self.grpc_server.start()
        await self.mqtt_bridge.start()
        await self.gateways.resume()
        logger.info("iov-sdk 启动完成 cell=%s region=%s", self.settings.cell_id, self.settings.region)

    async def shutdown(self) -> None:
        self._stop.set()
        if self.grpc_server is not None:
            await self.grpc_server.stop()
            self.grpc_server = None
        await self.raw_consumer.shutdown()
        for task in self._tasks:
            task.cancel()
        for task in self._tasks:
            try:
                await task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
        await self.driver_runtime.shutdown()
        await self.audit.stop()
        await self.gateways.shutdown()
        await self.mqtt_bridge.stop()
        await self.events.close()
        await self.producer.stop()
        await self.redis.close()
        await self.db.close()
        await self.clickhouse.close()

    async def bootstrap_cell(self) -> None:
        if not self.settings.cell_id:
            return
        endpoint = {"url": self.settings.cell_endpoint} if self.settings.cell_endpoint else {}
        await self.cell_repo.upsert(
            self.settings.cell_id, self.settings.region, endpoint, {"weight": 1}
        )

    async def refresh_routing(self) -> None:
        cells = await self.cell_repo.list(self.settings.region or None)
        if not cells:
            return
        overlay: dict[str, tuple[str, int]] = {}
        self.routing.refresh(cells, overlay=overlay)

    def start_background(self) -> None:
        self._tasks.extend(
            [
                asyncio.create_task(self._outbox_loop(), name="outbox-dispatcher"),
                asyncio.create_task(self._timeout_loop(), name="command-timeout"),
                asyncio.create_task(self._export_loop(), name="export-runner"),
                asyncio.create_task(self._offline_loop(), name="offline-scanner"),
                asyncio.create_task(self._routing_loop(), name="routing-refresh"),
            ]
        )

    async def _outbox_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.command.dispatch_outbox(self.settings.background_task_batch)
            except Exception:  # noqa: BLE001 - 后台任务不得中断
                logger.exception("outbox 投递循环异常")
            await self._sleep(self.settings.outbox_dispatch_interval_s)

    async def _timeout_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.command.scan_timeouts(self.settings.background_task_batch)
            except Exception:  # noqa: BLE001
                logger.exception("指令超时扫描异常")
            await self._sleep(self.settings.timeout_scan_interval_s)

    async def _export_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.exports.run_pending(10)
            except Exception:  # noqa: BLE001
                logger.exception("导出任务循环异常")
            await self._sleep(self.settings.timeout_scan_interval_s)

    async def _offline_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.lifecycle.scan_offline(self.settings.background_task_batch)
            except Exception:  # noqa: BLE001
                logger.exception("离线扫描异常")
            await self._sleep(self.settings.heartbeat_default_interval_s)

    async def _routing_loop(self) -> None:
        while not self._stop.is_set():
            try:
                await self.refresh_routing()
                METRICS.routing_table_version.set(self.routing.table.version)
                METRICS.routing_cache_age_s.set(self.routing.age_s)
            except Exception:  # noqa: BLE001
                logger.exception("路由刷新异常")
            await self._sleep(self.settings.routing_table_pull_interval_s)

    async def _sleep(self, seconds: float) -> None:
        try:
            await asyncio.wait_for(self._stop.wait(), timeout=seconds)
        except asyncio.TimeoutError:
            return


def build_container(settings: Settings) -> Container:
    settings.validate_for_runtime()

    db = Postgres(settings)
    redis = RedisStore(settings)
    producer = RedpandaProducer(settings)
    clickhouse = ClickHouseClient(settings)
    store = ObjectStore(settings)

    registry_repo = DeviceRegistryRepository(db)
    model_repo = ModelDefinitionRepository(db)
    mapping_repo = MappingRepository(db)
    pending_repo = PendingGovernanceRepository(db)
    driver_repo = DriverRepository(db)
    config_repo = ConfigVersionRepository(db)
    config_delivery_repo = ConfigDeliveryRepository(db)
    subscription_repo = SubscriptionRepository(db)
    masking_repo = MaskingPolicyRepository(db)
    cell_repo = CellRepository(db)
    tenant_repo = TenantRepository(db)
    credential_repo = ApiCredentialRepository(db)
    command_repo = CommandRepository(db)
    export_repo = ExportTaskRepository(db)
    replay_repo = ReplayTaskRepository(db)
    dlq_replay_repo = EventDlqReplayRepository(db)
    audit_repo = AuditRepository(db, settings.audit_hmac_key)
    cert_repo = DeviceCertificateRepository(db)
    edge_repo = EdgeAgentRepository(db)
    ingest_repo = DeviceIngestRepository(db)
    gateway_repo = GatewayRepository(db)
    inbound_webhook_repo = InboundWebhookRepository(db)
    consumption_policy_repo = TenantConsumptionPolicyRepository(db)

    routing = RoutingService(max_staleness_s=settings.routing_max_staleness_s)
    degrade = DegradationManager()
    failover = FailoverOrchestrator(
        FailoverBudget(
            detect_s=settings.cell_failed_after_s,
            metadata_restore_s=settings.cell_metadata_restore_deadline_s,
            route_switch_s=settings.cell_route_switch_deadline_s,
            verify_s=settings.cell_verify_deadline_s,
            end_to_end_rto_s=settings.cell_end_to_end_rto_s,
            critical_tenant_rto_s=settings.cell_critical_tenant_rto_s,
        )
    )
    region = RegionAutonomy(
        autonomy_on_partition=settings.region_autonomy_on_partition,
        batch_size=settings.region_reconcile_batch,
    )
    addressing = ConnectionAddressing(
        routing,
        jitter_range=(settings.reconnect_jitter_min_s, settings.reconnect_jitter_max_s),
        admission_per_s=settings.admission_per_cluster_per_s,
    )

    audit_repo_service = AuditService(audit_repo, redis)
    tenants = TenantService(tenant_repo, audit_repo)
    lifecycle = LifecycleService(
        registry_repo, audit_repo, heartbeat_interval_s=settings.heartbeat_default_interval_s
    )
    registry = RegistryService(
        db,
        registry_repo,
        audit_repo,
        lifecycle,
        settings,
        assign_cell=routing.assign,
        quota_check=tenants.check_device_quota,
    )
    models = ModelService(model_repo, audit_repo)
    mapping = MappingService(mapping_repo, model_repo, pending_repo, audit_repo)
    driver = DriverService(driver_repo, audit_repo, settings)
    command = CommandService(command_repo, registry_repo, audit_repo, settings, producer)
    northbound_mqtt = NorthboundMqttPublisher(settings)
    events = EventService(
        clickhouse,
        subscription_repo,
        audit_repo,
        registry_repo,
        northbound_mqtt,
        webhook_timeout_s=settings.northbound_webhook_timeout_s,
        mqtt_max_attempts=settings.northbound_mqtt_max_attempts,
        mqtt_retry_backoff_s=settings.northbound_mqtt_retry_backoff_s,
        webhook_max_attempts=settings.northbound_webhook_max_attempts,
        webhook_retry_backoff_s=settings.northbound_webhook_retry_backoff_s,
        dlq_replays=dlq_replay_repo,
        dlq_replay_batch_limit=settings.northbound_dlq_replay_batch_limit,
    )
    channel_hub = NorthboundChannelHub(settings, registry_repo)
    raw_policy = TenantConsumptionPolicyService(
        consumption_policy_repo, cache_ttl_s=settings.raw_policy_cache_s
    )
    consumer_monitor = ConsumerMonitor()
    normalizer = StreamNormalizer(
        registry_repo,
        model_repo,
        mapping,
        events,
        producer,
        settings,
        channel_hub,
        store=store,
        redis=redis,
        policies=raw_policy,
        monitor=consumer_monitor,
    )
    raw_consumer = RawConsumerController(normalizer, settings, redis, consumer_monitor)

    def cell_for_device(device_id: Any) -> str | None:
        try:
            return routing.resolve(device_id)
        except Exception:  # noqa: BLE001 - 路由缺失时回落到本 Cell
            return settings.cell_id or None

    router = QueryRouter(
        client_for=lambda cell: clickhouse,
        cell_for_device=cell_for_device,
        concurrency=settings.query_router_concurrency,
        cell_timeout_s=settings.query_router_cell_timeout_s,
    )
    data = DataService(clickhouse, router, masking_repo, registry_repo, store, settings)
    exports = ExportService(
        settings, export_repo, clickhouse, store, registry_repo, tenant_repo, masking_repo, audit_repo
    )
    config = ConfigService(config_repo, config_delivery_repo, audit_repo, settings)
    tokens = TokenVerifier(settings, redis)
    credentials = CredentialService(credential_repo, redis, settings, audit_repo)
    auth = RequestAuthenticator(tokens, credentials, tenants, redis, settings)
    device_ca = CertificateAuthority.from_settings(settings)
    certificates = DeviceCertificateService(
        device_ca, cert_repo, registry_repo, audit_repo, redis, settings
    )
    device_access = DeviceAccessService(
        device_ca, cert_repo, registry_repo, tenants, redis, settings
    )
    edge = EdgeService(edge_repo, registry_repo, model_repo, mapping, events, audit_repo, settings)
    ingest = DeviceIngestService(ingest_repo, tenants, redis, producer, settings)
    mqtt_bridge = MqttIngestBridge(ingest, settings)
    gateways = GatewayService(gateway_repo, registry_repo, audit_repo, producer, settings)
    inbound_webhooks = InboundWebhookService(inbound_webhook_repo, redis, audit_repo, settings)
    notifier = AlertNotifier(
        webhook_url=settings.alert_webhook_url,
        webhook_secret=settings.alert_webhook_secret,
        timeout_s=settings.alert_timeout_s,
    )
    driver_runtime = DriverRuntimeService(
        driver_repo,
        audit_repo,
        settings,
        notifier,
        lifecycle=lifecycle,
        registry=registry_repo,
        events=events,
        channels=channel_hub,
    )

    return Container(
        settings=settings,
        db=db,
        redis=redis,
        producer=producer,
        clickhouse=clickhouse,
        store=store,
        registry_repo=registry_repo,
        model_repo=model_repo,
        mapping_repo=mapping_repo,
        pending_repo=pending_repo,
        driver_repo=driver_repo,
        config_repo=config_repo,
        config_delivery_repo=config_delivery_repo,
        subscription_repo=subscription_repo,
        masking_repo=masking_repo,
        cell_repo=cell_repo,
        tenant_repo=tenant_repo,
        credential_repo=credential_repo,
        command_repo=command_repo,
        export_repo=export_repo,
        replay_repo=replay_repo,
        dlq_replay_repo=dlq_replay_repo,
        audit_repo=audit_repo,
        cert_repo=cert_repo,
        edge_repo=edge_repo,
        ingest_repo=ingest_repo,
        gateway_repo=gateway_repo,
        inbound_webhook_repo=inbound_webhook_repo,
        consumption_policy_repo=consumption_policy_repo,
        routing=routing,
        degrade=degrade,
        failover=failover,
        region=region,
        addressing=addressing,
        tenants=tenants,
        lifecycle=lifecycle,
        registry=registry,
        models=models,
        mapping=mapping,
        driver=driver,
        driver_runtime=driver_runtime,
        command=command,
        events=events,
        northbound_mqtt=northbound_mqtt,
        channel_hub=channel_hub,
        grpc_server=None,
        normalizer=normalizer,
        raw_policy=raw_policy,
        raw_consumer=raw_consumer,
        data=data,
        exports=exports,
        config=config,
        auth=auth,
        tokens=tokens,
        credentials=credentials,
        certificates=certificates,
        device_access=device_access,
        edge=edge,
        ingest=ingest,
        mqtt_bridge=mqtt_bridge,
        gateways=gateways,
        inbound_webhooks=inbound_webhooks,
        audit=audit_repo_service,
        notifier=notifier,
    )
