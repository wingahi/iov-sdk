import { createRouter, createWebHistory, type RouteRecordRaw } from 'vue-router'
import { useSessionStore } from '@/stores/session'

declare module 'vue-router' {
  interface RouteMeta {
    titleKey?: string
    perm?: string
    public?: boolean
  }
}

const routes: RouteRecordRaw[] = [
  { path: '/', redirect: '/ops' },
  {
    path: '/login',
    name: 'login',
    component: () => import('@/views/LoginView.vue'),
    meta: { public: true, titleKey: 'login.title' },
  },
  {
    path: '/403',
    name: 'forbidden',
    component: () => import('@/views/ForbiddenView.vue'),
    meta: { public: true, titleKey: 'forbidden.title' },
  },
  {
    path: '/',
    component: () => import('@/layouts/ConsoleLayout.vue'),
    children: [
      {
        path: 'ops',
        name: 'ops',
        component: () => import('@/views/OpsDashboardView.vue'),
        meta: { titleKey: 'nav.ops', perm: 'health:read' },
      },
      {
        path: 'devices',
        name: 'devices',
        component: () => import('@/views/catalog/DeviceListView.vue'),
        meta: { titleKey: 'nav.devices', perm: 'device:read' },
      },
      {
        path: 'devices/:deviceId',
        name: 'device-detail',
        component: () => import('@/views/catalog/DeviceDetailView.vue'),
        meta: { titleKey: 'nav.devices', perm: 'device:read' },
      },
      {
        path: 'vendors',
        name: 'vendors',
        component: () => import('@/views/catalog/VendorListView.vue'),
        meta: { titleKey: 'nav.vendors', perm: 'vendor:read' },
      },
      {
        path: 'device-models',
        name: 'device-models',
        component: () => import('@/views/catalog/DeviceModelListView.vue'),
        meta: { titleKey: 'nav.deviceModels', perm: 'device_model:read' },
      },
      {
        path: 'models',
        name: 'models',
        component: () => import('@/views/governance/ModelListView.vue'),
        meta: { titleKey: 'nav.models', perm: 'model:read' },
      },
      {
        path: 'mappings',
        name: 'mappings',
        component: () => import('@/views/governance/MappingListView.vue'),
        meta: { titleKey: 'nav.mappings', perm: 'mapping:read' },
      },
      {
        path: 'mappings/:mappingId/debug',
        name: 'mapping-debug',
        component: () => import('@/views/governance/MappingDebugView.vue'),
        meta: { titleKey: 'mappingDebug.title', perm: 'mapping:read' },
      },
      {
        path: 'drivers',
        name: 'drivers',
        component: () => import('@/views/governance/DriverListView.vue'),
        meta: { titleKey: 'nav.drivers', perm: 'driver:read' },
      },
      {
        path: 'driver-instances',
        name: 'driver-instances',
        component: () => import('@/views/governance/DriverInstanceListView.vue'),
        meta: { titleKey: 'nav.driverInstances', perm: 'driver:read' },
      },
      {
        path: 'driver-instances/:instanceId',
        name: 'driver-instance-detail',
        component: () => import('@/views/governance/DriverInstanceDetailView.vue'),
        meta: { titleKey: 'nav.driverInstances', perm: 'driver:read' },
      },
      {
        path: 'gateways',
        name: 'gateways',
        component: () => import('@/views/runtime/GatewayListView.vue'),
        meta: { titleKey: 'nav.gateways', perm: 'gateway:read' },
      },
      {
        path: 'gateways/:gatewayId',
        name: 'gateway-detail',
        component: () => import('@/views/runtime/GatewayDetailView.vue'),
        meta: { titleKey: 'nav.gateways', perm: 'gateway:read' },
      },
      {
        path: 'edges',
        name: 'edges',
        component: () => import('@/views/runtime/EdgeListView.vue'),
        meta: { titleKey: 'nav.edges', perm: 'edge:read' },
      },
      {
        path: 'edges/:edgeId',
        name: 'edge-detail',
        component: () => import('@/views/runtime/EdgeDetailView.vue'),
        meta: { titleKey: 'nav.edges', perm: 'edge:read' },
      },
      {
        path: 'commands/:commandId',
        name: 'command-detail',
        component: () => import('@/views/runtime/CommandDetailView.vue'),
        meta: { titleKey: 'commandDetail.title', perm: 'command:read' },
      },
      {
        path: 'alarms',
        name: 'alarms',
        component: () => import('@/views/runtime/AlarmListView.vue'),
        meta: { titleKey: 'nav.alarms', perm: 'alarm:read' },
      },
      {
        path: 'subscriptions',
        name: 'subscriptions',
        component: () => import('@/views/runtime/SubscriptionListView.vue'),
        meta: { titleKey: 'nav.subscriptions', perm: 'subscription:read' },
      },
      {
        path: 'configs',
        name: 'configs',
        component: () => import('@/views/governance/ConfigListView.vue'),
        meta: { titleKey: 'nav.configs', perm: 'config:read' },
      },
      {
        path: 'tenants',
        name: 'tenants',
        component: () => import('@/views/admin/TenantListView.vue'),
        meta: { titleKey: 'nav.tenants', perm: 'tenant:read' },
      },
      {
        path: 'audit-logs',
        name: 'audit-logs',
        component: () => import('@/views/admin/AuditLogView.vue'),
        meta: { titleKey: 'nav.audit', perm: 'audit:read' },
      },
      {
        path: 'exports',
        name: 'exports',
        component: () => import('@/views/admin/ExportTaskView.vue'),
        meta: { titleKey: 'nav.exports', perm: 'export:read' },
      },
    ],
  },
  { path: '/:pathMatch(.*)*', redirect: '/ops' },
]

const router = createRouter({
  history: createWebHistory(),
  routes,
})

router.beforeEach((to) => {
  const session = useSessionStore()
  if (to.meta.public) {
    return true
  }
  if (!session.isAuthenticated) {
    return { name: 'login', query: { redirect: to.fullPath } }
  }
  if (to.meta.perm && !session.has(to.meta.perm)) {
    return { name: 'forbidden' }
  }
  return true
})

export default router
