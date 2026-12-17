import { http } from './client'
import type {
  ConfigScope,
  ConfigVersion,
  Driver,
  DriverConfigPushResult,
  DriverHealth,
  DriverInstance,
  DriverInstanceList,
  DriverInstanceStart,
  DriverInvokeResult,
  DriverManifest,
  Mapping,
  MappingCreate,
  MappingValidation,
  ModelDefinition,
  ModelDefinitionCreate,
  Page,
} from './types'

export const governanceApi = {
  listModels: (query?: { cursor?: string; limit?: number }) =>
    http.get<Page<ModelDefinition>>('/v1/models', query),

  getModel: (modelId: string, version?: string) =>
    http.get<ModelDefinition>(`/v1/models/${encodeURIComponent(modelId)}`, { version }),

  listModelVersions: (modelId: string) =>
    http.get<Page<ModelDefinition>>(`/v1/models/${encodeURIComponent(modelId)}/versions`),

  createModel: (payload: ModelDefinitionCreate) =>
    http.post<ModelDefinition>('/v1/models', payload),

  publishModel: (modelId: string, payload?: { definitionId?: string; sample?: Record<string, unknown> }) =>
    http.post<ModelDefinition>(`/v1/models/${encodeURIComponent(modelId)}/publish`, payload ?? {}),

  deleteModel: (modelId: string, version?: string) =>
    http.delete<void>(`/v1/models/${encodeURIComponent(modelId)}${version ? `?version=${encodeURIComponent(version)}` : ''}`),

  listMappings: (query?: { modelId?: string; cursor?: string; limit?: number }) =>
    http.get<Page<Mapping>>('/v1/mappings', query),

  createMapping: (payload: MappingCreate) => http.post<Mapping>('/v1/mappings', payload),

  updateMapping: (mappingId: string, payload: MappingCreate) =>
    http.put<Mapping>(`/v1/mappings/${mappingId}`, { ...payload, mappingId }),

  deleteMapping: (mappingId: string) => http.delete<void>(`/v1/mappings/${mappingId}`),

  validateMapping: (mappingId: string) =>
    http.post<MappingValidation>(`/v1/mappings/${mappingId}/validate`),

  validateMappingPayload: (mapping: MappingCreate) =>
    http.post<MappingValidation>('/v1/mappings/validate', { mapping }),

  listDrivers: (query?: { cursor?: string; limit?: number }) =>
    http.get<Page<Driver>>('/v1/drivers', query),

  getDriver: (driverId: string) => http.get<Driver>(`/v1/drivers/${driverId}`),

  registerDriver: (manifest: DriverManifest) => http.post<Driver>('/v1/drivers', manifest),

  upgradeDriver: (driverId: string, payload: { version: string; percent: number }) =>
    http.post<Driver>(`/v1/drivers/${driverId}/upgrade`, payload),

  rollbackDriver: (driverId: string) =>
    http.post<Driver>(`/v1/drivers/${driverId}/rollback`),

  startDriverInstance: (driverId: string, payload: DriverInstanceStart) =>
    http.post<DriverInstance>(`/v1/drivers/${driverId}/instances`, payload),

  listDriverInstances: (query?: { driverId?: string; cellId?: string; state?: string; limit?: number }) =>
    http.get<DriverInstanceList>('/v1/driver-instances', query),

  getDriverInstance: (instanceId: string) =>
    http.get<DriverInstance>(`/v1/driver-instances/${instanceId}`),

  driverInstanceHealth: (instanceId: string, query?: { limit?: number }) =>
    http.get<DriverHealth>(`/v1/driver-instances/${instanceId}/health`, query),

  stopDriverInstance: (instanceId: string) =>
    http.post<DriverInstance>(`/v1/driver-instances/${instanceId}/stop`),

  restartDriverInstance: (instanceId: string) =>
    http.post<DriverInstance>(`/v1/driver-instances/${instanceId}/restart`),

  invokeDriverInstance: (instanceId: string, payload: { method: string; params?: Record<string, unknown>; timeoutMs?: number }) =>
    http.post<DriverInvokeResult>(`/v1/driver-instances/${instanceId}/invoke`, payload),

  pushDriverInstanceConfig: (instanceId: string, config: Record<string, unknown>) =>
    http.post<DriverConfigPushResult>(`/v1/driver-instances/${instanceId}/config`, { config }),

  listConfigs: (query?: { cursor?: string; limit?: number }) =>
    http.get<Page<ConfigVersion>>('/v1/configs', query),

  publishConfig: (payload: { scope: ConfigScope; payload: Record<string, unknown>; version: string }) =>
    http.post<ConfigVersion>('/v1/configs', payload),

  rollbackConfig: (versionId: string) =>
    http.post<ConfigVersion>(`/v1/configs/${versionId}/rollback`),
}
