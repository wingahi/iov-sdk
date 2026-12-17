import { http } from './client'
import type { AuditLog, ExportCreate, ExportTask, Page, Tenant } from './types'

export const adminApi = {
  listTenants: () => http.get<Page<Tenant>>('/v1/tenants'),

  getTenant: (tenantId: string) => http.get<Tenant>(`/v1/tenants/${tenantId}`),

  deleteTenant: (tenantId: string) => http.delete<void>(`/v1/tenants/${tenantId}`),

  createTenant: (payload: {
    name: string
    status: 'ACTIVE' | 'SUSPENDED'
    quotas: {
      devices: number
      connections: number
      qps: number
      storageBytes: number
      commands: number
    }
  }) => http.post<Tenant>('/v1/tenants', payload),

  queryAuditLogs: (query?: {
    from?: string
    to?: string
    cursor?: string
    limit?: number
  }) => http.get<Page<AuditLog>>('/v1/audit-logs', query),

  createExport: (payload: ExportCreate) => http.post<ExportTask>('/v1/exports', payload),

  listExports: (query?: { cursor?: string; limit?: number }) =>
    http.get<Page<ExportTask>>('/v1/exports', query),

  getExport: (taskId: string) => http.get<ExportTask>(`/v1/exports/${taskId}`),

  cancelExport: (taskId: string) => http.post<ExportTask>(`/v1/exports/${taskId}/cancel`),

  deleteExport: (taskId: string) => http.delete<void>(`/v1/exports/${taskId}`),
}
