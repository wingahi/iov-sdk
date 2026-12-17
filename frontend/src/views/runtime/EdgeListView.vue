<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('edges.title') }}</h2>
      <el-button size="small" @click="load(true)">{{ t('common.refresh') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="name" :label="t('edges.name')" min-width="160">
        <template #default="{ row }">{{ row.name || '-' }}</template>
      </el-table-column>
      <el-table-column :label="t('edges.edgeId')" min-width="200">
        <template #default="{ row }"><span class="mono">{{ row.edgeId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('edges.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="statusType(row.status)" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="cellId" :label="t('edges.cellId')" width="130" />
      <el-table-column :label="t('edges.thresholdCount')" width="100">
        <template #default="{ row }">{{ row.thresholdRules?.length ?? 0 }}</template>
      </el-table-column>
      <el-table-column :label="t('edges.lastSeenAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.lastSeenAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('edges.lastFlushAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.lastFlushAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="120" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="openDetail(row)">{{ t('common.detail') }}</el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button v-if="nextCursor" size="small" :loading="loading" @click="load(false)">
        {{ t('common.loadMore') }}
      </el-button>
    </div>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { edgeApi } from '@/api/edge'
import type { EdgeAgent } from '@/api/types'
import { formatTime } from '@/utils/format'

const { t } = useI18n()
const router = useRouter()

const items = ref<EdgeAgent[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' {
  if (status === 'ACTIVE') return 'success'
  if (status === 'OFFLINE') return 'warning'
  return 'info'
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await edgeApi.listEdges({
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

function openDetail(row: any): void {
  void router.push(`/edges/${encodeURIComponent(row.edgeId)}`)
}

onMounted(() => void load(true))
</script>
