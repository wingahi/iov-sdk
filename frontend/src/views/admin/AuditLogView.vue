<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('audit.title') }}</h2>
      <el-button v-perm="'export:create'" size="small" type="primary" @click="exportAudit">
        {{ t('common.export') }}
      </el-button>
    </div>

    <div class="toolbar">
      <el-date-picker
        v-model="range"
        type="datetimerange"
        :start-placeholder="t('common.from')"
        :end-placeholder="t('common.to')"
      />
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="reset">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.ts) }}</template>
      </el-table-column>
      <el-table-column prop="actor" :label="t('audit.actor')" width="150" />
      <el-table-column prop="action" :label="t('audit.action')" min-width="160" />
      <el-table-column prop="target" :label="t('audit.target')" min-width="240">
        <template #default="{ row }"><span class="mono">{{ row.target }}</span></template>
      </el-table-column>
      <el-table-column :label="t('audit.result')" width="110">
        <template #default="{ row }">
          <el-tag :type="row.result === 'SUCCESS' ? 'success' : 'danger'" size="small">{{ row.result }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('audit.securityCritical')" width="120">
        <template #default="{ row }">
          <el-tag v-if="row.securityCritical" type="danger" size="small">critical</el-tag>
          <span v-else class="muted">-</span>
        </template>
      </el-table-column>
      <el-table-column :label="t('audit.hash')" min-width="180">
        <template #default="{ row }"><span class="mono">{{ row.hash.slice(0, 16) }}…</span></template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="100" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button v-if="nextCursor" size="small" :loading="loading" @click="load(false)">
        {{ t('common.loadMore') }}
      </el-button>
    </div>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="760px">
      <el-descriptions v-if="detail" :column="1" border size="small">
        <el-descriptions-item :label="t('common.id')"><span class="mono">{{ detail.auditId }}</span></el-descriptions-item>
        <el-descriptions-item :label="t('audit.actor')">{{ detail.actor }}</el-descriptions-item>
        <el-descriptions-item :label="t('audit.action')">{{ detail.action }}</el-descriptions-item>
        <el-descriptions-item :label="t('audit.target')"><span class="mono">{{ detail.target }}</span></el-descriptions-item>
        <el-descriptions-item :label="t('audit.result')">{{ detail.result }}</el-descriptions-item>
        <el-descriptions-item :label="t('audit.hash')"><span class="mono">{{ detail.hash }}</span></el-descriptions-item>
        <el-descriptions-item :label="'prevHash'"><span class="mono">{{ detail.prevHash }}</span></el-descriptions-item>
      </el-descriptions>
      <el-divider content-position="left">{{ t('audit.before') }}</el-divider>
      <pre class="json-block">{{ pretty(detail?.before) }}</pre>
      <el-divider content-position="left">{{ t('audit.after') }}</el-divider>
      <pre class="json-block">{{ pretty(detail?.after) }}</pre>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { adminApi } from '@/api/admin'
import type { AuditLog } from '@/api/types'
import { formatTime, pretty, toIso } from '@/utils/format'

const { t } = useI18n()

function defaultRange(): [Date, Date] {
  const now = new Date()
  return [new Date(now.getTime() - 7 * 24 * 3600 * 1000), now]
}

const items = ref<AuditLog[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const range = ref<[Date, Date] | null>(defaultRange())
const detailDialog = ref(false)
const detail = ref<AuditLog | null>(null)

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await adminApi.queryAuditLogs({
      from: range.value ? toIso(range.value[0]) : undefined,
      to: range.value ? toIso(range.value[1]) : undefined,
      cursor: reset ? undefined : nextCursor.value ?? undefined,
      limit: 50,
    })
    items.value = reset ? page.items : [...items.value, ...page.items]
    nextCursor.value = page.nextCursor
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function reset(): void {
  range.value = defaultRange()
  void load(true)
}

function showDetail(row: any): void {
  detail.value = row
  detailDialog.value = true
}

async function exportAudit(): Promise<void> {
  if (!range.value) {
    ElMessage.warning(t('common.timeRange'))
    return
  }
  try {
    const task = await adminApi.createExport({
      dataType: 'audit',
      format: 'json',
      fromTime: toIso(range.value[0]) ?? new Date().toISOString(),
      toTime: toIso(range.value[1]) ?? new Date().toISOString(),
    })
    ElMessage.success(`${t('audit.exportStarted')}: ${task.taskId}`)
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

onMounted(() => void load(true))
</script>
