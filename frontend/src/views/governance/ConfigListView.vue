<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('configs.title') }}</h2>
      <el-button v-perm="'config:write'" size="small" type="primary" @click="openPublish">
        {{ t('common.publish') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="version" :label="t('common.version')" width="130" />
      <el-table-column prop="revision" :label="t('configs.revision')" width="90" />
      <el-table-column :label="t('configs.scope')" min-width="300">
        <template #default="{ row }"><span class="mono">{{ scopeText(row) }}</span></template>
      </el-table-column>
      <el-table-column :label="t('common.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="row.status === 'ACTIVE' ? 'success' : 'info'" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('configs.signature')" min-width="200">
        <template #default="{ row }"><span class="mono">{{ row.signature }}</span></template>
      </el-table-column>
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="140" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'config:write'" link type="warning" size="small" @click="rollback(row)">
            {{ t('common.rollback') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button v-if="nextCursor" size="small" :loading="loading" @click="load(false)">
        {{ t('common.loadMore') }}
      </el-button>
    </div>

    <el-dialog v-model="publishDialog" :title="t('configs.publishTitle')" width="720px">
      <el-form label-width="140px">
        <el-form-item :label="t('common.version')" required><el-input v-model="form.version" placeholder="1.0.0" /></el-form-item>
        <el-form-item :label="t('configs.tenantId')"><el-input v-model="form.tenantId" placeholder="uuid (optional)" /></el-form-item>
        <el-form-item :label="t('configs.cellId')"><el-input v-model="form.cellId" placeholder="cell-01 (optional)" /></el-form-item>
        <el-form-item :label="t('configs.siteId')"><el-input v-model="form.siteId" placeholder="uuid (optional)" /></el-form-item>
        <el-form-item :label="t('configs.percent')">
          <el-input-number v-model="form.percent" :min="1" :max="100" />
        </el-form-item>
        <el-form-item :label="t('configs.payload')">
          <el-input v-model="form.payload" type="textarea" :rows="10" class="mono" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="publishDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="publish">{{ t('common.publish') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="720px">
      <pre class="json-block">{{ pretty(detail) }}</pre>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { ConfigVersion } from '@/api/types'
import { formatTime, parseJson, pretty } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<ConfigVersion[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const saving = ref(false)
const publishDialog = ref(false)
const detailDialog = ref(false)
const detail = ref<unknown>(null)
const form = reactive({
  version: '1.0.0',
  tenantId: '',
  cellId: '',
  siteId: '',
  percent: 100,
  payload: '{}',
})

function scopeText(row: any): string {
  const scope = row.scope ?? {}
  return JSON.stringify(scope)
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await governanceApi.listConfigs({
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

function openPublish(): void {
  Object.assign(form, {
    version: '1.0.0',
    tenantId: '',
    cellId: '',
    siteId: '',
    percent: 100,
    payload: '{}',
  })
  publishDialog.value = true
}

async function publish(): Promise<void> {
  if (!form.version.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  let payload: Record<string, unknown>
  try {
    payload = parseJson<Record<string, unknown>>(form.payload, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    await governanceApi.publishConfig({
      version: form.version.trim(),
      scope: {
        tenantId: form.tenantId.trim() || null,
        cellId: form.cellId.trim() || null,
        siteId: form.siteId.trim() || null,
        percent: form.percent,
      },
      payload,
    })
    publishDialog.value = false
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function rollback(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('configs.rollbackTitle'), t('configs.rollbackConfirm'))
    await governanceApi.rollbackConfig(row.versionId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function showDetail(row: any): void {
  detail.value = row
  detailDialog.value = true
}

onMounted(() => void load(true))
</script>
