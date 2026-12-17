<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('exports.title') }}</h2>
      <div style="display: flex; align-items: center; gap: 12px">
        <el-switch v-model="autoRefresh" :active-text="t('exports.autoRefresh')" />
        <el-button size="small" @click="load(true)">{{ t('common.refresh') }}</el-button>
      </div>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.taskId }}</span></template>
      </el-table-column>
      <el-table-column prop="dataType" :label="t('exports.dataType')" width="120" />
      <el-table-column prop="format" :label="t('exports.format')" width="100" />
      <el-table-column :label="t('common.status')" width="130">
        <template #default="{ row }">
          <el-tag :type="statusType(row.status)" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="rowCount" :label="t('exports.rowCount')" width="110" />
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="280" fixed="right">
        <template #default="{ row }">
          <el-button
            v-perm="'export:read'"
            link
            type="primary"
            size="small"
            :disabled="!row.downloadUrl"
            @click="download(row)"
          >
            {{ t('exports.download') }}
          </el-button>
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button
            v-if="row.status === 'PENDING' || row.status === 'RUNNING'"
            v-perm="'export:delete'"
            link
            type="warning"
            size="small"
            @click="cancelTask(row)"
          >
            {{ t('exports.cancelTask') }}
          </el-button>
          <el-button
            v-else
            v-perm="'export:delete'"
            link
            type="danger"
            size="small"
            @click="remove(row)"
          >
            {{ t('common.delete') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button v-if="nextCursor" size="small" :loading="loading" @click="load(false)">
        {{ t('common.loadMore') }}
      </el-button>
    </div>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="760px">
      <pre class="json-block">{{ pretty(detail) }}</pre>
      <div v-if="detail && !detail.downloadUrl" class="muted">{{ t('exports.notReady') }}</div>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref, watch } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { adminApi } from '@/api/admin'
import type { ExportTask } from '@/api/types'
import { formatTime, pretty } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<ExportTask[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const autoRefresh = ref(true)
const detailDialog = ref(false)
const detail = ref<ExportTask | null>(null)
let timer: number | undefined

const hasRunning = computed(() =>
  items.value.some((item) => item.status === 'PENDING' || item.status === 'RUNNING'),
)

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (status === 'COMPLETED') return 'success'
  if (status === 'FAILED') return 'danger'
  if (status === 'RUNNING') return 'primary'
  if (status === 'CANCELED') return 'info'
  return 'warning'
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await adminApi.listExports({
      cursor: reset ? undefined : nextCursor.value ?? undefined,
      limit: 20,
    })
    items.value = reset ? page.items : [...items.value, ...page.items]
    nextCursor.value = page.nextCursor
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function showDetail(row: any): void {
  detail.value = row
  detailDialog.value = true
}

function download(row: any): void {
  if (!row.downloadUrl) {
    ElMessage.warning(t('exports.notReady'))
    return
  }
  window.open(row.downloadUrl, '_blank', 'noopener')
}

async function cancelTask(row: any): Promise<void> {
  try {
    await adminApi.cancelExport(row.taskId)
    ElMessage.success(t('exports.canceled'))
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function remove(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), t('exports.deleteConfirm'))
    await adminApi.deleteExport(row.taskId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function schedule(): void {
  window.clearInterval(timer)
  if (autoRefresh.value && hasRunning.value) {
    timer = window.setInterval(() => void load(true), 30000)
  }
}

watch([autoRefresh, hasRunning], schedule)

onMounted(async () => {
  await load(true)
  schedule()
})

onUnmounted(() => window.clearInterval(timer))
</script>
