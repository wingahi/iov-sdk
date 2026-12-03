<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('ops.title') }}</h2>
      <div style="display: flex; align-items: center; gap: 12px">
        <el-switch v-model="autoRefresh" :active-text="t('ops.autoRefresh')" />
        <el-button size="small" @click="load">{{ t('common.refresh') }}</el-button>
        <el-button size="small" type="primary" @click="router.push('/devices')">
          {{ t('ops.drilldown') }}
        </el-button>
      </div>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <div class="stat-grid">
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.status') }}</div>
        <div class="stat-value">
          <el-tag :type="ready?.status === 'ready' ? 'success' : 'danger'">
            {{ ready?.status ?? '-' }}
          </el-tag>
        </div>
      </div>
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.cell') }}</div>
        <div class="stat-value mono">{{ ready?.cellId ?? '-' }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.region') }}</div>
        <div class="stat-value mono">{{ ready?.region ?? '-' }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.degrade') }}</div>
        <div class="stat-value">{{ ready?.degradeLevel ?? '-' }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.routingVersion') }}</div>
        <div class="stat-value">{{ ready?.routingTableVersion ?? '-' }}</div>
      </div>
      <div class="stat-card">
        <div class="stat-label">{{ t('ops.routingCacheAge') }}</div>
        <div class="stat-value">
          {{ ready ? `${ready.routingCacheAgeSeconds}${t('ops.seconds')}` : '-' }}
        </div>
      </div>
    </div>

    <el-card shadow="never">
      <template #header>
        <div style="display: flex; justify-content: space-between">
          <span>{{ t('ops.metrics') }}</span>
          <span class="muted">{{ t('ops.lastUpdated') }}: {{ lastUpdated || '-' }}</span>
        </div>
      </template>
      <el-table :data="metricRows" stripe size="small">
        <el-table-column prop="name" :label="t('ops.metric')" min-width="260">
          <template #default="{ row }">
            <span class="mono">{{ row.name }}</span>
          </template>
        </el-table-column>
        <el-table-column prop="value" :label="t('ops.value')" width="200" align="right" />
      </el-table>
    </el-card>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { systemApi } from '@/api/system'
import type { ReadyState } from '@/api/types'
import { formatTime } from '@/utils/format'

const { t } = useI18n()
const router = useRouter()

const ready = ref<ReadyState | null>(null)
const metrics = ref<Record<string, number>>({})
const error = ref('')
const lastUpdated = ref('')
const autoRefresh = ref(true)
let timer: number | undefined

const KEY_METRICS = [
  'degrade_level',
  'routing_cache_age_s',
  'routing_table_version',
  'reconnect_rate',
  'spool_usage_ratio',
  'standby_capacity_ratio',
  'dlq_total',
  'mapping_failure_total',
  'mapping_pending_governance_total',
  'audit_chain_verify_failure_total',
  'auth_denied_total',
  'auth_crl_age_s',
  'command_late_reply_total',
  'ch_query_partial_total',
  'export_task_total',
]

const metricRows = computed(() =>
  Object.entries(metrics.value)
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([name, value]) => ({ name, value: Number.isInteger(value) ? value : value.toFixed(3) })),
)

function parseMetrics(text: string): Record<string, number> {
  const result: Record<string, number> = {}
  for (const line of text.split('\n')) {
    if (!line || line.startsWith('#')) continue
    const match = /^([a-zA-Z_:][a-zA-Z0-9_:]*)(\{.*\})?\s+([-+0-9.eE]+)$/.exec(line.trim())
    if (!match) continue
    const name = match[1]
    const value = Number(match[3])
    if (Number.isNaN(value)) continue
    if (!KEY_METRICS.includes(name)) continue
    result[name] = (result[name] ?? 0) + value
  }
  return result
}

async function load(): Promise<void> {
  error.value = ''
  try {
    const [readyResult, metricsText] = await Promise.all([systemApi.ready(), systemApi.metrics()])
    ready.value = readyResult
    metrics.value = parseMetrics(metricsText)
    lastUpdated.value = formatTime(new Date().toISOString())
  } catch (err) {
    error.value = (err as Error).message
  }
}

watch(autoRefresh, (enabled) => {
  window.clearInterval(timer)
  if (enabled) timer = window.setInterval(load, 30000)
})

onMounted(() => {
  void load()
  if (autoRefresh.value) timer = window.setInterval(load, 30000)
})

onUnmounted(() => window.clearInterval(timer))
</script>
