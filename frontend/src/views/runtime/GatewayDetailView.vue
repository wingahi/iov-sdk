<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="router.push('/gateways')">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ gateway?.name ?? gatewayId }}</h2>
        <el-tag v-if="gateway" :type="statusType(gateway.status)" size="small">{{ gateway.status }}</el-tag>
      </div>
      <div style="display: flex; gap: 8px">
        <el-button size="small" @click="refresh">{{ t('common.refresh') }}</el-button>
        <el-button
          v-if="gateway && isStoppable(gateway.status)"
          v-perm="'gateway:control'"
          size="small"
          type="danger"
          plain
          @click="stop"
        >
          {{ t('gateways.stop') }}
        </el-button>
        <el-button
          v-else
          v-perm="'gateway:control'"
          size="small"
          type="success"
          @click="start"
        >
          {{ t('gateways.start') }}
        </el-button>
      </div>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-tabs v-model="activeTab">
      <el-tab-pane :label="t('gateways.overview')" name="overview">
        <el-card v-loading="loading" shadow="never">
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('common.id')">
              <span class="mono">{{ gateway?.gatewayId ?? gatewayId }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('gateways.name')">{{ gateway?.name ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.protocol')">{{ gateway?.protocol ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.status')">{{ gateway?.status ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.tenant')">
              <span class="mono">{{ gateway?.tenantId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('gateways.lastStartedAt')">
              {{ formatTime(gateway?.lastStartedAt) }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('common.createdAt')">{{ formatTime(gateway?.createdAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.updatedAt')">{{ formatTime(gateway?.updatedAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.description')" :span="2">
              {{ gateway?.description || '-' }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('gateways.lastError')" :span="2">
              <span class="muted">{{ gateway?.lastError || '-' }}</span>
            </el-descriptions-item>
          </el-descriptions>
          <div class="muted" style="margin: 16px 0 8px">{{ t('gateways.healthState') }}</div>
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('gateways.health')">{{ health?.status ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.connections')">{{ health?.connections ?? 0 }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.lastError')">{{ health?.lastError ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('gateways.lastStartedAt')">
              {{ formatTime(health?.startedAt) }}
            </el-descriptions-item>
          </el-descriptions>
          <pre class="json-block" style="margin-top: 12px">{{ pretty(health?.stats ?? {}) }}</pre>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('gateways.connectionsTitle')" name="connections">
        <el-table v-loading="loading" :data="connections" stripe size="small" border>
          <el-table-column prop="deviceKey" :label="t('gateways.deviceKey')" min-width="160" />
          <el-table-column prop="state" :label="t('common.status')" width="130" />
          <el-table-column prop="remoteAddr" :label="t('gateways.remoteAddr')" min-width="180" />
          <el-table-column prop="sessionId" :label="t('gateways.sessionId')" min-width="200" />
          <el-table-column :label="t('edges.lastSeenAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.lastSeenAt) }}</template>
          </el-table-column>
        </el-table>
      </el-tab-pane>

      <el-tab-pane :label="t('gateways.points')" name="points">
        <el-table v-loading="loading" :data="points" stripe size="small" border>
          <el-table-column prop="source" :label="t('gateways.pointSource')" min-width="200" />
          <el-table-column prop="target" :label="t('gateways.pointTarget')" min-width="180" />
          <el-table-column prop="deviceKey" :label="t('gateways.deviceKey')" min-width="160" />
          <el-table-column prop="dataType" :label="t('gateways.dataType')" width="120" />
          <el-table-column prop="scale" :label="t('gateways.scale')" width="90" />
          <el-table-column prop="offset" :label="t('gateways.offset')" width="90" />
          <el-table-column prop="unit" :label="t('gateways.unit')" width="90" />
          <el-table-column :label="t('gateways.writable')" width="90">
            <template #default="{ row }">
              <el-tag :type="row.writable ? 'warning' : 'info'" size="small">
                {{ row.writable ? 'Y' : 'N' }}
              </el-tag>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>
    </el-tabs>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { gatewayApi } from '@/api/gateway'
import type { Gateway, GatewayConnection, GatewayHealth, GatewayPoint } from '@/api/types'
import { formatTime, pretty } from '@/utils/format'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const gatewayId = String(route.params.gatewayId ?? '')
const gateway = ref<Gateway | null>(null)
const health = ref<GatewayHealth | null>(null)
const connections = ref<GatewayConnection[]>([])
const points = ref<GatewayPoint[]>([])
const loading = ref(false)
const error = ref('')
const activeTab = ref('overview')

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (status === 'RUNNING') return 'success'
  if (status === 'STARTING') return 'primary'
  if (status === 'DEGRADED' || status === 'FAILED') return 'danger'
  return 'info'
}

function isStoppable(status: string): boolean {
  return ['RUNNING', 'STARTING', 'DEGRADED', 'FAILED'].includes(status)
}

async function loadGateway(): Promise<void> {
  loading.value = true
  error.value = ''
  try {
    gateway.value = await gatewayApi.getGateway(gatewayId)
  } catch (err) {
    error.value = (err as Error).message
  } finally {
    loading.value = false
  }
}

async function loadHealth(): Promise<void> {
  try {
    health.value = await gatewayApi.gatewayHealth(gatewayId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function loadConnections(): Promise<void> {
  try {
    connections.value = (await gatewayApi.gatewayConnections(gatewayId, { limit: 100 })).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function loadPoints(): Promise<void> {
  try {
    points.value = (await gatewayApi.listPoints(gatewayId)).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function refresh(): Promise<void> {
  await Promise.all([loadGateway(), loadHealth(), loadConnections(), loadPoints()])
}

async function start(): Promise<void> {
  try {
    gateway.value = await gatewayApi.startGateway(gatewayId)
    ElMessage.success(t('common.success'))
    await loadHealth()
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function stop(): Promise<void> {
  try {
    await ElMessageBox.confirm(t('gateways.stopConfirm'), t('gateways.stop'), { type: 'warning' })
    gateway.value = await gatewayApi.stopGateway(gatewayId)
    ElMessage.success(t('common.success'))
    await loadHealth()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void refresh())
</script>
