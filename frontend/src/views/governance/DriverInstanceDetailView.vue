<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="router.push('/driver-instances')">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ t('driverInstances.title') }}</h2>
        <el-tag v-if="instance" :type="stateType(instance.state)" size="small">{{ instance.state }}</el-tag>
      </div>
      <div style="display: flex; gap: 8px">
        <el-button size="small" @click="refresh">{{ t('common.refresh') }}</el-button>
        <el-button v-perm="'driver:operate'" size="small" @click="openInvoke">
          {{ t('driverInstances.invoke') }}
        </el-button>
        <el-button v-perm="'driver:operate'" size="small" @click="openConfig">
          {{ t('driverInstances.config') }}
        </el-button>
        <el-button v-if="instance && isActive(instance.state)" v-perm="'driver:operate'" size="small" @click="restart">
          {{ t('driverInstances.restart') }}
        </el-button>
        <el-button
          v-if="instance && isActive(instance.state)"
          v-perm="'driver:operate'"
          size="small"
          type="danger"
          plain
          @click="stop"
        >
          {{ t('driverInstances.stop') }}
        </el-button>
      </div>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-tabs v-model="activeTab">
      <el-tab-pane :label="t('driverInstances.overview')" name="overview">
        <el-card v-loading="loading" shadow="never">
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('driverInstances.instanceId')">
              <span class="mono">{{ instance?.instanceId ?? instanceId }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.driver')">
              <span class="mono">{{ instance?.driverId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('common.version')">{{ instance?.version ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.cellId')">{{ instance?.cellId ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.state')">{{ instance?.state ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.restarts')">{{ instance?.restartCount ?? 0 }}</el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.containerId')">
              <span class="mono">{{ instance?.containerId || '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.ipcSocket')">
              <span class="mono">{{ instance?.ipcSocket || '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.imageDigest')" :span="2">
              <span class="mono">{{ instance?.imageDigest || '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.startedAt')">
              {{ formatTime(instance?.startedAt) }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.stoppedAt')">
              {{ formatTime(instance?.stoppedAt) }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.lastError')" :span="2">
              <span class="muted">{{ instance?.lastError || '-' }}</span>
            </el-descriptions-item>
          </el-descriptions>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('driverInstances.health')" name="health">
        <el-card v-loading="loading" shadow="never">
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('driverInstances.state')">{{ health?.state ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.circuit')">
              <el-tag :type="circuitType(health?.circuitState)" size="small">{{ health?.circuitState ?? '-' }}</el-tag>
            </el-descriptions-item>
            <el-descriptions-item :label="t('driverInstances.restarts')">{{ health?.restarts ?? 0 }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.updatedAt')">{{ formatTime(health?.updatedAt) }}</el-descriptions-item>
          </el-descriptions>
          <div class="muted" style="margin: 16px 0 8px">{{ t('driverInstances.lastHealth') }}</div>
          <pre class="json-block">{{ pretty(health?.lastHealth ?? {}) }}</pre>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('driverInstances.healthHistory')" name="history">
        <el-table v-loading="loading" :data="health?.history ?? []" stripe size="small" border>
          <el-table-column :label="t('common.createdAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.ts) }}</template>
          </el-table-column>
          <el-table-column prop="state" :label="t('driverInstances.state')" width="130" />
          <el-table-column prop="restarts" :label="t('driverInstances.restarts')" width="100" />
          <el-table-column :label="t('driverInstances.metrics')" min-width="320">
            <template #default="{ row }">
              <span class="mono">{{ JSON.stringify(row.metrics) }}</span>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>
    </el-tabs>

    <el-dialog v-model="invokeDialog" :title="t('driverInstances.invokeTitle')" width="600px">
      <el-form label-width="120px">
        <el-form-item :label="t('driverInstances.method')" required>
          <el-select v-model="invokeForm.method" style="width: 100%">
            <el-option v-for="item in METHODS" :key="item" :label="item" :value="item" />
          </el-select>
        </el-form-item>
        <el-form-item :label="t('driverInstances.params')">
          <el-input v-model="invokeForm.params" type="textarea" :rows="8" class="mono" />
        </el-form-item>
        <el-form-item :label="t('deviceDetail.timeout')">
          <el-input-number v-model="invokeForm.timeoutMs" :min="1" :max="600000" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="invokeDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="invoke">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="configDialog" :title="t('driverInstances.configTitle')" width="600px">
      <el-form label-width="120px">
        <el-form-item :label="t('driverInstances.configPayload')">
          <el-input v-model="configText" type="textarea" :rows="10" class="mono" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="configDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="pushConfig">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="resultDialog" :title="resultTitle" width="640px">
      <pre class="json-block">{{ pretty(result) }}</pre>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { DriverHealth, DriverInstance } from '@/api/types'
import { formatTime, parseJson, pretty } from '@/utils/format'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const METHODS = ['info', 'health', 'collect', 'write', 'subscribe', 'on_config', 'connect', 'disconnect']
const instanceId = String(route.params.instanceId ?? '')
const instance = ref<DriverInstance | null>(null)
const health = ref<DriverHealth | null>(null)
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const activeTab = ref('overview')
const invokeDialog = ref(false)
const configDialog = ref(false)
const resultDialog = ref(false)
const resultTitle = ref('')
const result = ref<unknown>(null)
const configText = ref('{}')
const invokeForm = reactive({ method: 'info', params: '{}', timeoutMs: 5000 })

function stateType(value: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (value === 'RUNNING') return 'success'
  if (value === 'STARTING' || value === 'RESTARTING') return 'primary'
  if (value === 'DEGRADED' || value === 'OPEN' || value === 'FAILED') return 'danger'
  return 'info'
}

function circuitType(value?: string): 'success' | 'warning' | 'danger' | 'info' {
  if (value === 'CLOSED') return 'success'
  if (value === 'HALF_OPEN') return 'warning'
  if (value === 'OPEN') return 'danger'
  return 'info'
}

function isActive(value: string): boolean {
  return !['STOPPED', 'FAILED'].includes(value)
}

async function loadInstance(): Promise<void> {
  loading.value = true
  error.value = ''
  try {
    instance.value = await governanceApi.getDriverInstance(instanceId)
  } catch (err) {
    error.value = (err as Error).message
  } finally {
    loading.value = false
  }
}

async function loadHealth(): Promise<void> {
  try {
    health.value = await governanceApi.driverInstanceHealth(instanceId, { limit: 50 })
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function refresh(): Promise<void> {
  await Promise.all([loadInstance(), loadHealth()])
}

async function stop(): Promise<void> {
  try {
    await ElMessageBox.confirm(t('driverInstances.stopConfirm'), t('driverInstances.stop'), { type: 'warning' })
    instance.value = await governanceApi.stopDriverInstance(instanceId)
    ElMessage.success(t('common.success'))
    await loadHealth()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function restart(): Promise<void> {
  try {
    await ElMessageBox.confirm(t('driverInstances.restartConfirm'), t('driverInstances.restart'), { type: 'warning' })
    instance.value = await governanceApi.restartDriverInstance(instanceId)
    ElMessage.success(t('common.success'))
    await loadHealth()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function openInvoke(): void {
  Object.assign(invokeForm, { method: 'info', params: '{}', timeoutMs: 5000 })
  invokeDialog.value = true
}

async function invoke(): Promise<void> {
  let params: Record<string, unknown>
  try {
    params = parseJson<Record<string, unknown>>(invokeForm.params, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    const response = await governanceApi.invokeDriverInstance(instanceId, {
      method: invokeForm.method,
      params,
      timeoutMs: invokeForm.timeoutMs,
    })
    invokeDialog.value = false
    resultTitle.value = t('driverInstances.invokeResult')
    result.value = response.result
    resultDialog.value = true
    ElMessage.success(t('common.success'))
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

function openConfig(): void {
  const current = instance.value?.lastHealth?.config
  configText.value = JSON.stringify(current ?? { version: '1' }, null, 2)
  configDialog.value = true
}

async function pushConfig(): Promise<void> {
  let config: Record<string, unknown>
  try {
    config = parseJson<Record<string, unknown>>(configText.value, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    const response = await governanceApi.pushDriverInstanceConfig(instanceId, config)
    configDialog.value = false
    resultTitle.value = t('driverInstances.configResult')
    result.value = response
    resultDialog.value = true
    ElMessage.success(t('common.success'))
    await refresh()
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

onMounted(() => void refresh())
</script>
