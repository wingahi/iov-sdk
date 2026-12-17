import { http } from './client'
import type {
  Gateway,
  GatewayConnection,
  GatewayCreate,
  GatewayHealth,
  GatewayPoint,
  GatewayUpdate,
  Page,
} from './types'

export interface GatewayQuery {
  protocol?: string
  status?: string
  cursor?: string
  limit?: number
}

export const gatewayApi = {
  listGateways: (query?: GatewayQuery) => http.get<Page<Gateway>>('/v1/gateways', query),

  getGateway: (gatewayId: string) => http.get<Gateway>(`/v1/gateways/${gatewayId}`),

  createGateway: (payload: GatewayCreate) => http.post<Gateway>('/v1/gateways', payload),

  updateGateway: (gatewayId: string, payload: GatewayUpdate) =>
    http.patch<Gateway>(`/v1/gateways/${gatewayId}`, payload),

  deleteGateway: (gatewayId: string) => http.delete<void>(`/v1/gateways/${gatewayId}`),

  startGateway: (gatewayId: string) => http.post<Gateway>(`/v1/gateways/${gatewayId}/start`),

  stopGateway: (gatewayId: string) => http.post<Gateway>(`/v1/gateways/${gatewayId}/stop`),

  gatewayHealth: (gatewayId: string) => http.get<GatewayHealth>(`/v1/gateways/${gatewayId}/health`),

  gatewayConnections: (gatewayId: string, query?: { limit?: number }) =>
    http.get<Page<GatewayConnection>>(`/v1/gateways/${gatewayId}/connections`, query),

  listPoints: (gatewayId: string, query?: { deviceKey?: string }) =>
    http.get<Page<GatewayPoint>>(`/v1/gateways/${gatewayId}/points`, query),
}
