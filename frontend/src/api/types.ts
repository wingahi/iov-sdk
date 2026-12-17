/**
 * 北向 API 数据类型（与 backend `iov_sdk.contracts` 的 camelCase JSON 对齐）。
 * 设计约定：类型由 OpenAPI 生成；当前后端未暴露 openapi.json 导出脚本，
 * 因此在此手工镜像契约，字段名与《05-详细设计》§4 保持一致。
 */

export interface Page<T> {
  items: T[]
  nextCursor: string | null
}

export type DeviceStatus =
  | 'REGISTERED'
  | 'ACTIVE'
  | 'DEGRADED'
  | 'OFFLINE'
  | 'MIGRATING'
  | 'RETIRED'

export type AlertLevel = 'critical' | 'major' | 'minor' | 'warning' | 'info'

export type AlarmState = 'ACTIVE' | 'ACKED' | 'SUPPRESSED' | 'CLEARED'

export type CommandState =
  | 'CREATED'
  | 'QUEUED'
  | 'SENT'
  | 'ACKED'
  | 'RUNNING'
  | 'SUCCEEDED'
  | 'REJECTED'
  | 'FAILED'
  | 'EXPIRED'
  | 'TIMEOUT'
  | 'CANCELED'

export type EventType = 'telemetry' | 'event' | 'alarm' | 'lifecycle' | 'command_reply' | 'raw_ingested'

export interface Vendor {
  vendorId: string
  tenantId: string
  name: string
  contact: string | null
  sdkVersion: string | null
  licenseTerms: string | null
  protocols: string[]
  compatibility: Record<string, unknown>
  createdAt: string
  updatedAt: string
}

export interface VendorCreate {
  name: string
  contact?: string
  sdkVersion?: string
  licenseTerms?: string
  protocols?: string[]
  compatibility?: Record<string, unknown>
}

export interface DeviceModel {
  modelId: string
  tenantId: string
  vendorId: string
  name: string
  deviceType: string
  protocol: string
  capabilities: string[]
  firmwareRange: string | null
  modelVersion: string
  createdAt: string
  updatedAt: string
}

export interface DeviceModelCreate {
  vendorId: string
  name: string
  deviceType: string
  protocol: string
  capabilities?: string[]
  firmwareRange?: string
  modelVersion?: string
}

export interface Device {
  deviceId: string
  deviceKey: string
  tenantId: string
  driverId: string
  modelId: string
  mappingId: string | null
  siteId: string | null
  roomId: string | null
  assetId: string | null
  firmwareVersion: string | null
  status: DeviceStatus
  cellId: string
  epoch: number
  installLocation: string | null
  ip: string | null
  contact: string | null
  labels: Record<string, string>
  replacedBy: string | null
  replacedAt: string | null
  createdAt: string
  updatedAt: string
}

export interface DeviceCreate {
  deviceId?: string
  deviceKey: string
  driverId: string
  modelId: string
  mappingId?: string | null
  siteId?: string | null
  roomId?: string | null
  assetId?: string | null
  firmwareVersion?: string | null
  installLocation?: string | null
  ip?: string | null
  contact?: string | null
  labels?: Record<string, string>
}

export interface DeviceUpdate {
  deviceKey?: string
  driverId?: string
  modelId?: string
  mappingId?: string | null
  siteId?: string | null
  firmwareVersion?: string | null
  installLocation?: string | null
  ip?: string | null
  contact?: string | null
  labels?: Record<string, string>
}

export interface DeviceTag {
  key: string
  value: string
}

export interface DeviceVersions {
  deviceId: string
  driverVersion: string | null
  modelVersion: string | null
  mappingVersion: string | null
  firmwareVersion: string | null
  configVersion: string | null
}

export interface DeviceReplaceRequest {
  newDeviceId?: string
  driverId?: string | null
  modelId?: string | null
  mappingId?: string | null
  firmwareVersion?: string | null
  reason?: string | null
}

export interface DeviceReplaceResult {
  old: Device
  new: Device
}

export interface ImportTask {
  taskId: string
  status: string
  total: number
  accepted: number
  rejected: number
  failures: Array<Record<string, unknown>>
  createdAt: string
  updatedAt: string
}

export interface ModelProperty {
  key: string
  name: string
  type: 'float' | 'int' | 'bool' | 'string' | 'enum'
  unit?: string | null
  dimension?: string | null
  min?: number | null
  max?: number | null
  default?: unknown
  access?: 'r' | 'rw' | 'w'
  enum?: Record<string, string> | null
}

export interface ModelEvent {
  key: string
  name: string
  level: AlertLevel
  params?: Record<string, string>
  dedupeWindowSec?: number
  suppressExpr?: string
}

export interface ModelService {
  key: string
  name: string
  input?: Record<string, string>
  output?: Record<string, string>
  timeoutMs?: number
  idempotency: 'required' | 'optional'
  asyncReply: boolean
}

export interface ModelDefinitionCreate {
  modelId: string
  productKey: string
  modelVersion: string
  schemaVersion: string
  properties?: ModelProperty[]
  events?: ModelEvent[]
  services?: ModelService[]
}

export interface ModelDefinition extends ModelDefinitionCreate {
  definitionId: string
  tenantId: string
  status: string
  createdAt: string
  publishedAt: string | null
}

export type MappingScopeType = 'device' | 'model' | 'tenant'

export interface MappingScope {
  type: MappingScopeType
  deviceId?: string | null
  modelId?: string | null
}

export interface MappingRule {
  source: string
  target: string
  transform?: string | null
  unit?: string | null
  enum?: Record<string, string> | null
  lookup?: string | null
}

export interface MappingCreate {
  mappingKey: string
  mappingVersion: string
  modelId: string
  scope: MappingScope
  rules: MappingRule[]
}

export interface Mapping extends MappingCreate {
  mappingId: string
  tenantId: string
  status: string
  createdAt: string
  updatedAt: string
}

export interface MappingValidation {
  valid: boolean
  errors: Array<Record<string, unknown>>
  targets: string[]
}

export interface DriverManifest {
  driverId: string
  version: string
  protocol: string
  entrypoint: string
  runtime: string
  ipcVersion: string
  resources?: { cpu?: string; memory?: string }
  network?: { allow?: string[] }
  deviceAccess?: { serial?: string[]; usb?: string[] }
  compatibility?: { platform?: string; models?: string[] }
  signature: { alg: string; value: string }
}

export interface Driver {
  driverId: string
  driverKey: string
  protocol: string
  currentVersion: string | null
  versions: Array<Record<string, unknown>>
  createdAt: string
  updatedAt: string
}

export interface ConfigScope {
  tenantId?: string | null
  cellId?: string | null
  siteId?: string | null
  percent?: number
}

export interface ConfigVersion {
  versionId: string
  tenantId: string
  version: string
  revision: number
  scope: ConfigScope
  payload: Record<string, unknown>
  status: string
  signature: string
  createdAt: string
  publishedAt: string | null
}

export interface TenantQuotas {
  devices: number
  connections: number
  qps: number
  storageBytes: number
  commands: number
}

export interface Tenant {
  tenantId: string
  name: string
  status: string
  quotas: TenantQuotas
  createdAt: string
  updatedAt: string
}

export interface AuditLog {
  auditId: string
  tenantId: string
  actor: string
  action: string
  target: string
  before: Record<string, unknown> | null
  after: Record<string, unknown> | null
  ts: string
  result: string
  prevHash: string
  hash: string
  securityCritical: boolean
}

export interface ExportTask {
  taskId: string
  dataType: string
  format: string
  status: string
  rowCount: number
  downloadUrl: string | null
  error: Record<string, unknown> | null
  createdAt: string
  updatedAt: string
}

export interface ExportCreate {
  dataType: 'devices' | 'telemetry' | 'events' | 'alarms' | 'audit'
  format?: 'parquet' | 'json'
  fromTime: string
  toTime: string
  deviceIds?: string[]
}

export interface SubscriptionFilter {
  deviceTypes?: string[]
  siteIds?: string[]
  deviceIds?: string[]
  eventTypes?: string[]
  levels?: AlertLevel[]
}

export interface SubscriptionTarget {
  type: 'mqtt' | 'webhook'
  topic?: string | null
  url?: string | null
  secret?: string | null
}

export interface Subscription {
  subscriptionId: string
  tenantId: string
  filter: SubscriptionFilter
  target: SubscriptionTarget
  cursor: string | null
  createdAt: string
  updatedAt: string
}

export interface EventEnvelope {
  eventId: string
  tenantId: string
  deviceId: string
  deviceKey: string
  eventType: EventType
  eventKey: string
  level: AlertLevel
  deviceTs: string
  serverTs: string
  modelId: string
  modelVersion: string
  mappingVersion: string
  schemaVersion: string
  rawCode: string
  payload: Record<string, unknown>
  rawRef: string
  replayOf: string | null
  isCurrent: boolean
  ingestVersion: number | null
}

export interface EventList {
  items: EventEnvelope[]
  nextCursor: string | null
  partial: boolean
  uncoveredCells: string[]
}

export interface Command {
  commandId: string
  tenantId: string
  deviceId: string
  service: string
  params: Record<string, unknown>
  timeoutMs: number
  idempotencyKey: string | null
  state: CommandState
  attempt: number
  cellId: string
  epoch: number
  expiresAt: string
  error: Record<string, unknown> | null
  createdAt: string
  updatedAt: string
}

export interface CommandCreate {
  service: string
  params?: Record<string, unknown>
  timeoutMs?: number
  idempotencyKey?: string | null
}

export interface Alarm {
  alarmId: string
  tenantId: string
  deviceId: string
  code: string
  level: AlertLevel
  state: string
  firstSeen: string
  lastSeen: string
  count: number
  clearedAt: string | null
  dedupeKey: string
  suppressedBy: string | null
  suppressedUntil: string | null
}

export interface AlarmPatch {
  action: 'ack' | 'silence' | 'clear'
  reason?: string | null
  until?: string | null
}

export interface PropertyRead {
  deviceId: string
  values: Record<string, unknown>
  epoch: number
  modelVersion: string | null
}

export interface ReadyState {
  status: string
  cellId: string
  region: string
  degradeLevel: string
  routingTableVersion: number
  routingCacheAgeSeconds: number
}

export interface Gateway {
  gatewayId: string
  tenantId: string
  name: string
  protocol: string
  status: string
  config: Record<string, unknown>
  description: string
  lastError: string | null
  lastStartedAt: string | null
  createdAt: string
  updatedAt: string
}

export interface GatewayHealth {
  gatewayId: string
  protocol: string
  status: string
  connections: number
  lastError: string | null
  startedAt: string | null
  stats: Record<string, unknown>
}

export interface GatewayConnection {
  connectionId: string
  gatewayId: string
  deviceId: string | null
  deviceKey: string
  state: string
  remoteAddr: string
  sessionId: string
  connectedAt: string | null
  lastSeenAt: string | null
  metrics: Record<string, unknown>
}

export interface GatewayPoint {
  pointId: string
  gatewayId: string
  tenantId: string
  protocol: string
  source: string
  target: string
  dataType: string
  scale: number
  offset: number
  unit: string | null
  enumMap: Record<string, string>
  writable: boolean
  deviceId: string | null
  deviceKey: string
  metadata: Record<string, unknown>
  createdAt: string
  updatedAt: string
}

export interface GatewayCreate {
  name: string
  protocol: string
  config?: Record<string, unknown>
  description?: string
}

export interface GatewayUpdate {
  name?: string
  config?: Record<string, unknown>
  description?: string
}

export interface EdgeThresholdRule {
  ruleId?: string | null
  field: string
  op: string
  threshold: number
  code: string
  level: AlertLevel
  message?: string | null
}

export interface EdgeAgent {
  tenantId: string
  edgeId: string
  name: string | null
  cellId: string | null
  siteId: string | null
  status: string
  thresholdRules: EdgeThresholdRule[]
  spoolMaxDays: number
  spoolMaxDiskRatio: number
  lastSeenAt: string | null
  lastIngestAt: string | null
  lastFlushAt: string | null
  createdAt: string | null
  updatedAt: string | null
}

export interface EdgeStatus {
  edgeId: string
  spoolCount: number
  spoolUsageRatio: number
  spoolOldestTs: string | null
  spoolMaxAttempts: number
  byPriority: Record<string, Record<string, unknown>>
  lastSeenAt: string | null
  lastIngestAt: string | null
  lastFlushAt: string | null
}

export interface EdgeAgentUpsert {
  name?: string
  cellId?: string
  siteId?: string
  status?: 'ACTIVE' | 'OFFLINE' | 'DISABLED'
  thresholdRules?: EdgeThresholdRule[]
  spoolMaxDays?: number
  spoolMaxDiskRatio?: number
}

export interface DriverInstance {
  instanceId: string
  driverId: string
  version: string
  cellId: string
  state: string
  containerId: string | null
  restartCount: number
  imageDigest: string | null
  ipcSocket: string | null
  lastHealth: Record<string, unknown> | null
  lastError: string | null
  startedAt: string | null
  stoppedAt: string | null
  updatedAt: string | null
}

export interface DriverInstanceList {
  items: DriverInstance[]
}

export interface DriverHealthPoint {
  ts: string
  state: string
  metrics: Record<string, unknown>
  restarts: number
}

export interface DriverHealth {
  instanceId: string
  driverId: string
  state: string
  circuitState: string
  restarts: number
  lastHealth: Record<string, unknown>
  updatedAt: string | null
  history: DriverHealthPoint[]
}

export interface DriverInstanceStart {
  version?: string | null
  cellId?: string | null
  config?: Record<string, unknown>
  credential?: string | null
}

export interface DriverInvokeResult {
  instanceId: string
  method: string
  result: unknown
}

export interface DriverConfigPushResult {
  instanceId: string
  collectionIntervalS: number
  result: unknown
}

export interface CommandAttempt {
  attempt: number
  ts: string
  error: Record<string, unknown> | null
  replyState: string | null
}

export interface CommandReplyRecord {
  replyId: string
  replyKey: string
  idempotencyKey: string | null
  replyState: string
  appliedState: CommandState
  error: Record<string, unknown> | null
  deviceTs: string | null
  receivedAt: string
  lateReply: boolean
}

export interface CommandReplyDetail {
  command: Command
  replies: CommandReplyRecord[]
  attempts: CommandAttempt[]
}
