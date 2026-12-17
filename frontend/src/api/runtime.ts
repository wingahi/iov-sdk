import { http } from './client'
import type {
  Alarm,
  AlarmPatch,
  Command,
  CommandCreate,
  CommandReplyDetail,
  EventList,
  Page,
  PropertyRead,
  Subscription,
  SubscriptionFilter,
  SubscriptionTarget,
} from './types'

export interface AlarmQuery {
  deviceId?: string
  state?: string
  level?: string
  from?: string
  to?: string
  limit?: number
}

export const runtimeApi = {
  createCommand: (deviceId: string, payload: CommandCreate) =>
    http.post<Command>(`/v1/devices/${deviceId}/commands`, payload),

  listCommands: (deviceId: string, query?: { cursor?: string; limit?: number }) =>
    http.get<Page<Command>>(`/v1/devices/${deviceId}/commands`, query),

  getCommand: (commandId: string) => http.get<Command>(`/v1/commands/${commandId}`),

  getCommandReplies: (commandId: string) =>
    http.get<CommandReplyDetail>(`/v1/commands/${commandId}/replies`),

  cancelCommand: (deviceId: string, commandId: string) =>
    http.post<Command>(`/v1/devices/${deviceId}/commands/${commandId}/cancel`),

  readProperties: (deviceId: string) =>
    http.get<PropertyRead>(`/v1/devices/${deviceId}/properties`),

  writeProperties: (deviceId: string, values: Record<string, unknown>, idempotencyKey?: string) =>
    http.put<Command>(`/v1/devices/${deviceId}/properties`, {
      values,
      idempotencyKey: idempotencyKey || null,
    }),

  callService: (
    deviceId: string,
    serviceKey: string,
    payload: { params?: Record<string, unknown>; timeoutMs?: number; idempotencyKey?: string | null },
  ) => http.post<Command>(`/v1/devices/${deviceId}/services/${serviceKey}`, payload),

  listEvents: (
    deviceId: string,
    query?: { eventType?: string; from?: string; to?: string; limit?: number },
  ) => http.get<EventList>(`/v1/devices/${deviceId}/events`, query),

  listAlarms: (query?: AlarmQuery) => http.get<{ items: Alarm[]; nextCursor: string | null }>('/v1/alarms', query),

  patchAlarm: (alarmId: string, payload: AlarmPatch) =>
    http.patch<Alarm>(`/v1/alarms/${alarmId}`, payload),

  listSubscriptions: () => http.get<Page<Subscription>>('/v1/subscriptions'),

  createSubscription: (payload: { filter: SubscriptionFilter; target: SubscriptionTarget }) =>
    http.post<Subscription>('/v1/subscriptions', payload),

  deleteSubscription: (subscriptionId: string) =>
    http.delete<void>(`/v1/subscriptions/${subscriptionId}`),
}
