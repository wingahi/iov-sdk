import { http, request } from './client'
import type {
  Device,
  DeviceCreate,
  DeviceModel,
  DeviceModelCreate,
  DeviceReplaceRequest,
  DeviceReplaceResult,
  DeviceTag,
  DeviceUpdate,
  DeviceVersions,
  ExportTask,
  ImportTask,
  Page,
  Vendor,
  VendorCreate,
} from './types'

export interface DeviceListQuery {
  status?: string
  siteId?: string
  cellId?: string
  cursor?: string
  limit?: number
}

export const catalogApi = {
  listVendors: (query?: { cursor?: string; limit?: number }) =>
    http.get<Page<Vendor>>('/v1/vendors', query),

  createVendor: (payload: VendorCreate) => http.post<Vendor>('/v1/vendors', payload),

  deleteVendor: (vendorId: string) => http.delete<void>(`/v1/vendors/${vendorId}`),

  listDeviceModels: (query?: { vendorId?: string; cursor?: string; limit?: number }) =>
    http.get<Page<DeviceModel>>('/v1/device-models', query),

  createDeviceModel: (payload: DeviceModelCreate) =>
    http.post<DeviceModel>('/v1/device-models', payload),

  deleteDeviceModel: (modelId: string) => http.delete<void>(`/v1/device-models/${modelId}`),

  listDevices: (query?: DeviceListQuery) => http.get<Page<Device>>('/v1/devices', query),

  getDevice: (deviceId: string) => http.get<Device>(`/v1/devices/${deviceId}`),

  createDevice: (payload: DeviceCreate) => http.post<Device>('/v1/devices', payload),

  updateDevice: (deviceId: string, payload: DeviceUpdate, ifMatch?: number) =>
    request<Device>('PATCH', `/v1/devices/${deviceId}`, {
      body: payload,
      headers: ifMatch === undefined ? {} : { 'If-Match': String(ifMatch) },
    }),

  deleteDevice: (deviceId: string) => http.delete<Device>(`/v1/devices/${deviceId}`),

  listTags: (deviceId: string) => http.get<DeviceTag[]>(`/v1/devices/${deviceId}/tags`),

  addTag: (deviceId: string, payload: DeviceTag) =>
    http.post<DeviceTag[]>(`/v1/devices/${deviceId}/tags`, payload),

  updateTag: (deviceId: string, key: string, value: string) =>
    http.put<DeviceTag[]>(`/v1/devices/${deviceId}/tags/${encodeURIComponent(key)}`, { value }),

  deleteTag: (deviceId: string, key: string) =>
    http.delete<DeviceTag[]>(`/v1/devices/${deviceId}/tags/${encodeURIComponent(key)}`),

  versions: (deviceId: string) =>
    http.get<DeviceVersions>(`/v1/devices/${deviceId}/versions`),

  replaceDevice: (deviceId: string, payload: DeviceReplaceRequest) =>
    http.post<DeviceReplaceResult>(`/v1/devices/${deviceId}/replace`, payload),

  importDevices: (rows: Array<Record<string, unknown>>) =>
    http.post<ImportTask>('/v1/devices/import', { rows }),

  exportDevices: () => http.get<ExportTask>('/v1/devices/export'),
}
