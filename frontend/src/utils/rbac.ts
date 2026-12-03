/**
 * 前端权限矩阵（镜像 backend `iov_sdk.modules.iam.rbac`）。
 * 仅用于路由/按钮级 UX 控制；最终鉴权始终由服务端执行。
 */

export const ALL_PERMISSIONS = [
  'vendor:read',
  'vendor:write',
  'device_model:read',
  'device_model:write',
  'device:read',
  'device:write',
  'device:delete',
  'tag:write',
  'device_import:write',
  'device_export:read',
  'model:read',
  'model:write',
  'model:publish',
  'mapping:read',
  'mapping:write',
  'driver:read',
  'driver:write',
  'driver:upgrade',
  'command:read',
  'command:send',
  'command:cancel',
  'property:read',
  'property:write',
  'service:call',
  'event:read',
  'alarm:read',
  'alarm:write',
  'subscription:read',
  'subscription:write',
  'config:read',
  'config:write',
  'tenant:read',
  'tenant:write',
  'audit:read',
  'export:create',
  'export:read',
  'credential:write',
  'health:read',
] as const

const READ_ONLY = ALL_PERMISSIONS.filter((permission) => permission.endsWith(':read'))

export const ROLE_PERMISSIONS: Record<string, readonly string[]> = {
  platform_admin: ['*'],
  tenant_admin: ALL_PERMISSIONS.filter((permission) => permission !== 'tenant:write'),
  platform_ops: [
    ...READ_ONLY,
    'device:write',
    'command:send',
    'command:cancel',
    'config:write',
    'driver:upgrade',
    'alarm:write',
    'export:create',
  ],
  vendor: [
    'vendor:read',
    'device_model:read',
    'model:read',
    'model:write',
    'model:publish',
    'mapping:read',
    'mapping:write',
    'driver:read',
    'driver:write',
    'device:read',
    'event:read',
  ],
  business_dev: [
    'vendor:read',
    'device_model:read',
    'device:read',
    'model:read',
    'mapping:read',
    'driver:read',
    'command:read',
    'command:send',
    'property:read',
    'property:write',
    'service:call',
    'event:read',
    'alarm:read',
    'alarm:write',
    'subscription:read',
    'subscription:write',
    'config:read',
    'export:create',
    'export:read',
  ],
  auditor: [...READ_ONLY, 'audit:read', 'export:create'],
  readonly: [...READ_ONLY],
}

export function permissionsFor(roles: readonly string[]): Set<string> {
  const granted = new Set<string>()
  for (const role of roles) {
    for (const permission of ROLE_PERMISSIONS[role] ?? []) {
      granted.add(permission)
    }
  }
  if (granted.has('*')) return new Set(ALL_PERMISSIONS)
  return granted
}
