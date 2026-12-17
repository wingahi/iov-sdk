import { http } from './client'
import type { EdgeAgent, EdgeAgentUpsert, EdgeStatus, Page } from './types'

export const edgeApi = {
  listEdges: (query?: { cursor?: string; limit?: number }) => http.get<Page<EdgeAgent>>('/v1/edges', query),

  getEdge: (edgeId: string) => http.get<EdgeAgent>(`/v1/edges/${encodeURIComponent(edgeId)}`),

  upsertEdge: (edgeId: string, payload: EdgeAgentUpsert) =>
    http.put<EdgeAgent>(`/v1/edges/${encodeURIComponent(edgeId)}`, payload),

  deleteEdge: (edgeId: string) => http.delete<void>(`/v1/edges/${encodeURIComponent(edgeId)}`),

  edgeStatus: (edgeId: string) => http.get<EdgeStatus>(`/v1/edges/${encodeURIComponent(edgeId)}/status`),
}
