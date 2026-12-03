import { defineStore } from 'pinia'
import { catalogApi } from '@/api/catalog'
import { permissionsFor } from '@/utils/rbac'

interface Claims {
  sub: string
  tenantId: string
  roles: string[]
  exp: number
}

interface PersistedSession {
  token: string
  activeTenantId: string | null
}

const STORAGE_KEY = 'iov.console.session'

function decodeBase64Url(value: string): string {
  const padded = value.replace(/-/g, '+').replace(/_/g, '/')
  const text = atob(padded.padEnd(Math.ceil(padded.length / 4) * 4, '='))
  return decodeURIComponent(
    Array.from(text)
      .map((char) => `%${char.charCodeAt(0).toString(16).padStart(2, '0')}`)
      .join(''),
  )
}

export function decodeClaims(token: string): Claims {
  const parts = token.split('.')
  if (parts.length !== 3) throw new Error('invalid token')
  const payload = JSON.parse(decodeBase64Url(parts[1])) as Record<string, unknown>
  const tenantId = String(payload.tenant_id ?? payload.tenantId ?? '')
  if (!tenantId) throw new Error('missing tenantId')
  const rawRoles = payload.roles ?? payload.role ?? []
  const roles = Array.isArray(rawRoles) ? rawRoles.map(String) : [String(rawRoles)]
  return {
    sub: String(payload.sub ?? ''),
    tenantId,
    roles,
    exp: Number(payload.exp ?? 0),
  }
}

function loadPersisted(): PersistedSession | null {
  const raw = localStorage.getItem(STORAGE_KEY)
  if (!raw) return null
  try {
    const parsed = JSON.parse(raw) as PersistedSession
    return parsed.token ? parsed : null
  } catch {
    return null
  }
}

export const useSessionStore = defineStore('session', {
  state: () => {
    const persisted = loadPersisted()
    let claims: Claims | null = null
    if (persisted) {
      try {
        claims = decodeClaims(persisted.token)
      } catch {
        claims = null
      }
    }
    return {
      token: persisted?.token ?? '',
      claims,
      activeTenantId: persisted?.activeTenantId ?? null,
      verified: false,
    }
  },
  getters: {
    isAuthenticated(state): boolean {
      if (!state.token || !state.claims) return false
      if (state.claims.exp && state.claims.exp * 1000 <= Date.now()) return false
      return true
    },
    permissions(state): Set<string> {
      return permissionsFor(state.claims?.roles ?? [])
    },
    tenantId(state): string {
      return state.activeTenantId || state.claims?.tenantId || ''
    },
    isPlatformAdmin(state): boolean {
      return (state.claims?.roles ?? []).includes('platform_admin')
    },
  },
  actions: {
    has(permission: string | undefined): boolean {
      if (!permission) return true
      return this.permissions.has(permission)
    },
    async login(token: string, tenantOverride?: string): Promise<void> {
      const trimmed = token.trim()
      const claims = decodeClaims(trimmed)
      if (claims.exp && claims.exp * 1000 <= Date.now()) {
        throw new Error('expired')
      }
      this.token = trimmed
      this.claims = claims
      this.activeTenantId = tenantOverride?.trim() || null
      // 以真实 API 校验服务端是否接受该令牌（device:read 对所有内置角色开放）
      try {
        await catalogApi.listDevices({ limit: 1 })
      } catch (error) {
        this.logout()
        throw error
      }
      this.verified = true
      this.persist()
    },
    switchTenant(tenantId: string | null): void {
      this.activeTenantId = tenantId || null
      this.persist()
    },
    logout(): void {
      this.token = ''
      this.claims = null
      this.activeTenantId = null
      this.verified = false
      localStorage.removeItem(STORAGE_KEY)
    },
    persist(): void {
      localStorage.setItem(
        STORAGE_KEY,
        JSON.stringify({ token: this.token, activeTenantId: this.activeTenantId }),
      )
    },
  },
})
