import { http } from './client'
import type { ReadyState } from './types'

export interface ConnectionAddress {
  protocol: string
  endpoint?: string
  url?: string
  code?: number
  reason?: string
  [key: string]: unknown
}

export const systemApi = {
  ready: () => http.get<ReadyState>('/readyz'),

  /** Prometheus 文本格式（附录 B 指标）。 */
  metrics: () => http.text('/metrics'),

  connectionAddress: (query: {
    protocol?: string
    deviceId: string
    currentCell?: string
    lastCell?: string
    leaseEpoch?: number
  }) => http.get<ConnectionAddress>('/v1/connection/address', query),
}
