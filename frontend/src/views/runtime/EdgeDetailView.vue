<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="router.push('/edges')">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ edge?.name || edgeId }}</h2>
        <el-tag v-if="edge" :type="statusType(edge.status)" size="small">{{ edge.status }}</el-tag>
      </div>
      <el-button size="small" @click="refresh">{{ t('common.refresh') }}</el-button>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-tabs v-model="activeTab">
      <el-tab-pane :label="t('gateways.overview')" name="overview">
        <el-card v-loading="loading" shadow="never">
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('edges.edgeId')">
              <span class="mono">{{ edge?.edgeId ?? edgeId }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('edges.name')">{{ edge?.name || '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.status')">{{ edge?.status ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.cellId')">{{ edge?.cellId || '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.siteId')">
              <span class="mono">{{ edge?.siteId || '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('common.tenant')">
              <span class="mono">{{ edge?.tenantId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('edges.lastSeenAt')">{{ formatTime(edge?.lastSeenAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.lastIngestAt')">
              {{ formatTime(edge?.lastIngestAt) }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('edges.lastFlushAt')">{{ formatTime(edge?.lastFlushAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.updatedAt')">{{ formatTime(edge?.updatedAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.localNormalize')" :span="2">
              {{ t('edges.normalizeHint') }}
            </el-descriptions-item>
          </el-descriptions>

          <div class="muted" style="margin: 16px 0 8px">{{ t('edges.spoolConfig') }}</div>
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('edges.spoolMaxDays')">{{ edge?.spoolMaxDays ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.spoolMaxDiskRatio')">
              {{ edge?.spoolMaxDiskRatio ?? '-' }}
            </el-descriptions-item>
          </el-descriptions>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('edges.thresholdRules')" name="rules">
        <el-table v-loading="loading" :data="edge?.thresholdRules ?? []" stripe size="small" border>
          <el-table-column prop="field" :label="t('edges.ruleField')" min-width="160" />
          <el-table-column prop="op" :label="t('edges.ruleOp')" width="100" />
          <el-table-column prop="threshold" :label="t('edges.ruleThreshold')" width="120" />
          <el-table-column prop="code" :label="t('edges.ruleCode')" min-width="160" />
          <el-table-column :label="t('edges.ruleLevel')" width="120">
            <template #default="{ row }">
              <el-tag :type="levelType(row.level)" size="small">{{ row.level }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column :label="t('edges.ruleMessage')" min-width="200">
            <template #default="{ row }">{{ row.message || '-' }}</template>
          </el-table-column>
        </el-table>
        <el-empty v-if="!edge || edge.thresholdRules.length === 0" :description="t('edges.noRules')" />
      </el-tab-pane>

      <el-tab-pane :label="t('edges.spoolStatus')" name="spool">
        <div class="toolbar">
          <el-button size="small" type="primary" :loading="loading" @click="loadStatus">
            {{ t('edges.refreshStatus') }}
          </el-button>
        </div>
        <el-card v-loading="loading" shadow="never">
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('edges.spoolCount')">{{ status?.spoolCount ?? 0 }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.spoolUsageRatio')">
              {{ status?.spoolUsageRatio ?? 0 }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('edges.spoolOldest')">{{ formatTime(status?.spoolOldestTs) }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.spoolMaxAttempts')">
              {{ status?.spoolMaxAttempts ?? 0 }}
            </el-descriptions-item>
            <el-descriptions-item :label="t('edges.lastIngestAt')">{{ formatTime(status?.lastIngestAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('edges.lastFlushAt')">{{ formatTime(status?.lastFlushAt) }}</el-descriptions-item>
          </el-descriptions>
          <div class="muted" style="margin: 16px 0 8px">{{ t('edges.byPriority') }}</div>
          <pre class="json-block">{{ pretty(status?.byPriority ?? {}) }}</pre>
        </el-card>
      </el-tab-pane>
    </el-tabs>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { edgeApi } from '@/api/edge'
import type { EdgeAgent, EdgeStatus } from '@/api/types'
import { formatTime, pretty } from '@/utils/format'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const edgeId = String(route.params.edgeId ?? '')
const edge = ref<EdgeAgent | null>(null)
const status = ref<EdgeStatus | null>(null)
const loading = ref(false)
const error = ref('')
const activeTab = ref('overview')

function statusType(value: string): 'success' | 'warning' | 'info' {
  if (value === 'ACTIVE') return 'success'
  if (value === 'OFFLINE') return 'warning'
  return 'info'
}

function levelType(level: string): 'danger' | 'warning' | 'info' | 'primary' {
  if (level === 'critical') return 'danger'
  if (level === 'major' || level === 'minor') return 'warning'
  if (level === 'warning') return 'primary'
  return 'info'
}

async function loadEdge(): Promise<void> {
  loading.value = true
  error.value = ''
  try {
    edge.value = await edgeApi.getEdge(edgeId)
  } catch (err) {
    error.value = (err as Error).message
  } finally {
    loading.value = false
  }
}

async function loadStatus(): Promise<void> {
  try {
    status.value = await edgeApi.edgeStatus(edgeId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function refresh(): Promise<void> {
  await Promise.all([loadEdge(), loadStatus()])
}

onMounted(() => void refresh())
</script>
