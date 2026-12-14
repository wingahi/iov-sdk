/**
 * 北向 API 客户端：只访问 /v1 与系统端点，不绕过鉴权与租户边界。
 * - Bearer Token 由会话 Store 注入；
 * - 平台管理员可通过 X-Tenant-Id 切换租户（与后端 tenant_scope 对齐）；
 * - 统一解析 AppError 结构 { code, message, requestId, details }。
 */

const API_BASE = (import.meta.env.VITE_API_BASE as string | undefined) ?? ''

export interface ApiErrorBody {
  code: string
  message: string
  requestId: string
  details: Record<string, unknown>
}

export class ApiError extends Error {
  readonly code: string
  readonly requestId: string
  readonly details: Record<string, unknown>
  readonly status: number

  constructor(status: number, body: ApiErrorBody) {
    super(body.message)
    this.name = 'ApiError'
    this.status = status
    this.code = body.code
    this.requestId = body.requestId
    this.details = body.details ?? {}
  }
}

let tokenProvider: () => string | null = () => null
let tenantProvider: () => string | null = () => null
let unauthorizedHandler: () => void = () => undefined

export function configureApi(options: {
  token: () => string | null
  tenant: () => string | null
  onUnauthorized: () => void
}): void {
  tokenProvider = options.token
  tenantProvider = options.tenant
  unauthorizedHandler = options.onUnauthorized
}

type QueryValue = string | number | boolean | null | undefined

export interface RequestOptions {
  query?: object
  body?: unknown
  headers?: Record<string, string>
  raw?: boolean
}

function buildQuery(query?: object): string {
  if (!query) return ''
  const params = new URLSearchParams()
  for (const [key, value] of Object.entries(query as Record<string, QueryValue | QueryValue[]>)) {
    if (value === undefined || value === null || value === '') continue
    if (Array.isArray(value)) {
      for (const item of value) {
        if (item === undefined || item === null || item === '') continue
        params.append(key, String(item))
      }
    } else {
      params.append(key, String(value))
    }
  }
  const text = params.toString()
  return text ? `?${text}` : ''
}

export async function request<T>(
  method: 'GET' | 'POST' | 'PUT' | 'PATCH' | 'DELETE',
  path: string,
  options: RequestOptions = {},
): Promise<T> {
  const headers: Record<string, string> = { Accept: 'application/json', ...options.headers }
  const token = tokenProvider()
  if (token) headers.Authorization = `Bearer ${token}`
  const tenant = tenantProvider()
  if (tenant) headers['X-Tenant-Id'] = tenant
  if (options.body !== undefined) headers['Content-Type'] = 'application/json'

  let response: Response
  try {
    response = await fetch(`${API_BASE}${path}${buildQuery(options.query)}`, {
      method,
      headers,
      body: options.body === undefined ? undefined : JSON.stringify(options.body),
    })
  } catch (error) {
    throw new ApiError(0, {
      code: 'SYS_DEPENDENCY_UNAVAILABLE',
      message: (error as Error).message || '网络不可用',
      requestId: '',
      details: { dependency: 'network' },
    })
  }

  if (response.status === 401) {
    unauthorizedHandler()
  }

  if (!response.ok) {
    let body: ApiErrorBody = {
      code: `HTTP_${response.status}`,
      message: response.statusText || '请求失败',
      requestId: response.headers.get('x-request-id') ?? '',
      details: {},
    }
    try {
      const parsed = (await response.json()) as Partial<ApiErrorBody> & { detail?: unknown }
      if (typeof parsed.code === 'string') {
        body = {
          code: parsed.code,
          message: String(parsed.message ?? parsed.detail ?? '请求失败'),
          requestId: String(parsed.requestId ?? body.requestId),
          details: (parsed.details as Record<string, unknown>) ?? {},
        }
      }
    } catch {
      // 非 JSON 错误体，保留状态码信息
    }
    throw new ApiError(response.status, body)
  }

  if (response.status === 204) {
    return undefined as T
  }

  if (options.raw) {
    return (await response.text()) as unknown as T
  }

  const text = await response.text()
  if (!text) return undefined as T
  const contentType = response.headers.get('content-type') ?? ''
  if (!contentType.toLowerCase().includes('json')) {
    // 成功状态但非 JSON 响应（网关错误页、静态页兜底等）：给出可诊断错误而非 SyntaxError
    throw new ApiError(response.status, {
      code: 'SYS_INVALID_RESPONSE',
      message: `响应不是 JSON（HTTP ${response.status}，Content-Type: ${contentType || '未知'}）`,
      requestId: response.headers.get('x-request-id') ?? '',
      details: { contentType },
    })
  }
  return JSON.parse(text) as T
}

export const http = {
  get: <T>(path: string, query?: RequestOptions['query']) => request<T>('GET', path, { query }),
  post: <T>(path: string, body?: unknown, query?: RequestOptions['query']) =>
    request<T>('POST', path, { body, query }),
  put: <T>(path: string, body?: unknown) => request<T>('PUT', path, { body }),
  patch: <T>(path: string, body?: unknown) => request<T>('PATCH', path, { body }),
  delete: <T>(path: string) => request<T>('DELETE', path),
  text: (path: string) => request<string>('GET', path, { raw: true }),
}
