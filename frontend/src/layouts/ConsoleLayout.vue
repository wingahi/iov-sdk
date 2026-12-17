<template>
  <el-container style="height: 100%">
    <el-aside class="layout-aside" width="220px">
      <div class="brand">{{ t('app.short') }}</div>
      <el-menu
        class="side-menu"
        :default-active="activeMenu"
        background-color="#1f2d3d"
        text-color="rgba(255,255,255,0.75)"
        active-text-color="#409eff"
        router
      >
        <template v-for="group in visibleGroups" :key="group.title">
          <el-menu-item-group :title="t(group.title)">
            <el-menu-item v-for="item in group.items" :key="item.name" :index="item.name">
              {{ t(item.label) }}
            </el-menu-item>
          </el-menu-item-group>
        </template>
      </el-menu>
    </el-aside>

    <el-container>
      <el-header class="layout-header" height="56px">
        <div class="layout-title">{{ pageTitle }}</div>
        <div style="display: flex; align-items: center; gap: 12px">
          <el-tag v-if="session.tenantId" type="info" effect="plain" class="mono">
            {{ t('common.tenant') }}: {{ session.tenantId }}
          </el-tag>
          <el-button v-if="session.isPlatformAdmin" size="small" @click="openTenant">
            {{ t('common.tenant') }}
          </el-button>
          <el-select :model-value="locale" size="small" style="width: 110px" @change="changeLocale">
            <el-option label="中文" value="zh-CN" />
            <el-option label="English" value="en-US" />
          </el-select>
          <el-dropdown trigger="click" @command="onCommand">
            <span style="cursor: pointer; display: flex; align-items: center; gap: 6px">
              <el-avatar :size="26">{{ (session.claims?.sub || 'U').slice(0, 1).toUpperCase() }}</el-avatar>
              <span class="muted">{{ session.claims?.sub || '-' }}</span>
            </span>
            <template #dropdown>
              <el-dropdown-menu>
                <el-dropdown-item command="logout">{{ t('nav.logout') }}</el-dropdown-item>
              </el-dropdown-menu>
            </template>
          </el-dropdown>
        </div>
      </el-header>

      <el-main style="padding: 0">
        <router-view />
      </el-main>
    </el-container>

    <el-dialog v-model="tenantDialog" :title="t('common.tenant')" width="520px">
      <el-select v-model="selectedTenant" filterable clearable style="width: 100%">
        <el-option :label="t('common.all')" value="" />
        <el-option
          v-for="item in tenantOptions"
          :key="item.tenantId"
          :label="`${item.name} (${item.tenantId})`"
          :value="item.tenantId"
        />
      </el-select>
      <div class="muted" style="margin-top: 8px">
        通过 X-Tenant-Id 切换租户，仅平台管理员可用；切换后页面将重新加载。
      </div>
      <template #footer>
        <el-button @click="tenantDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" @click="applyTenant">{{ t('common.confirm') }}</el-button>
      </template>
    </el-dialog>
  </el-container>
</template>

<script setup lang="ts">
import { computed, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { adminApi } from '@/api/admin'
import type { Tenant } from '@/api/types'
import { useSessionStore } from '@/stores/session'
import { setLocale, type Locale } from '@/i18n'

const { t, locale } = useI18n()
const route = useRoute()
const router = useRouter()
const session = useSessionStore()

interface MenuItem {
  name: string
  label: string
  perm: string
}

const groups: Array<{ title: string; items: MenuItem[] }> = [
  { title: 'nav.ops', items: [{ name: 'ops', label: 'nav.ops', perm: 'health:read' }] },
  {
    title: 'nav.catalog',
    items: [
      { name: 'devices', label: 'nav.devices', perm: 'device:read' },
      { name: 'vendors', label: 'nav.vendors', perm: 'vendor:read' },
      { name: 'device-models', label: 'nav.deviceModels', perm: 'device_model:read' },
    ],
  },
  {
    title: 'nav.governance',
    items: [
      { name: 'models', label: 'nav.models', perm: 'model:read' },
      { name: 'mappings', label: 'nav.mappings', perm: 'mapping:read' },
      { name: 'drivers', label: 'nav.drivers', perm: 'driver:read' },
      { name: 'driver-instances', label: 'nav.driverInstances', perm: 'driver:read' },
    ],
  },
  {
    title: 'nav.access',
    items: [
      { name: 'gateways', label: 'nav.gateways', perm: 'gateway:read' },
      { name: 'edges', label: 'nav.edges', perm: 'edge:read' },
    ],
  },
  {
    title: 'nav.runtime',
    items: [
      { name: 'alarms', label: 'nav.alarms', perm: 'alarm:read' },
      { name: 'subscriptions', label: 'nav.subscriptions', perm: 'subscription:read' },
    ],
  },
  {
    title: 'nav.platform',
    items: [
      { name: 'configs', label: 'nav.configs', perm: 'config:read' },
      { name: 'tenants', label: 'nav.tenants', perm: 'tenant:read' },
      { name: 'audit-logs', label: 'nav.audit', perm: 'audit:read' },
      { name: 'exports', label: 'nav.exports', perm: 'export:read' },
    ],
  },
]

const visibleGroups = computed(() =>
  groups
    .map((group) => ({ ...group, items: group.items.filter((item) => session.has(item.perm)) }))
    .filter((group) => group.items.length > 0),
)

const activeMenu = computed(() => {
  if (route.name === 'device-detail') return 'devices'
  if (route.name === 'mapping-debug') return 'mappings'
  if (route.name === 'driver-instance-detail') return 'driver-instances'
  if (route.name === 'gateway-detail') return 'gateways'
  if (route.name === 'edge-detail') return 'edges'
  return String(route.name ?? '')
})

const pageTitle = computed(() => {
  const key = route.meta.titleKey
  return key ? t(key) : t('app.short')
})

const tenantDialog = ref(false)
const tenantOptions = ref<Tenant[]>([])
const selectedTenant = ref('')

async function openTenant(): Promise<void> {
  selectedTenant.value = session.activeTenantId ?? ''
  tenantDialog.value = true
  try {
    tenantOptions.value = (await adminApi.listTenants()).items
  } catch (error) {
    ElMessage.error((error as Error).message)
  }
}

function applyTenant(): void {
  session.switchTenant(selectedTenant.value || null)
  tenantDialog.value = false
  window.location.reload()
}

function changeLocale(value: string): void {
  setLocale(value as Locale)
}

function onCommand(command: string): void {
  if (command === 'logout') {
    session.logout()
    void router.replace({ name: 'login' })
  }
}
</script>
