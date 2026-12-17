<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('models.title') }}</h2>
      <el-button v-perm="'model:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="modelId" :label="t('models.modelId')" min-width="180" />
      <el-table-column prop="productKey" :label="t('models.productKey')" width="150" />
      <el-table-column prop="modelVersion" :label="t('models.modelVersion')" width="120" />
      <el-table-column prop="schemaVersion" :label="t('models.schemaVersion')" width="130" />
      <el-table-column :label="t('common.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="row.status === 'PUBLISHED' ? 'success' : 'info'" size="small">
            {{ row.status }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('models.publishedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.publishedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="300" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button link type="primary" size="small" @click="showVersions(row)">{{ t('models.versions') }}</el-button>
          <el-button v-perm="'model:publish'" link type="warning" size="small" @click="publish(row)">
            {{ t('models.publish') }}
          </el-button>
          <el-button
            v-perm="'model:delete'"
            link
            type="danger"
            size="small"
            :disabled="row.status !== 'DRAFT'"
            :title="row.status === 'DRAFT' ? '' : t('models.deleteDraftOnly')"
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

    <el-dialog v-model="createDialog" :title="t('models.createTitle')" width="760px">
      <el-form label-width="150px">
        <el-form-item :label="t('models.modelId')" required><el-input v-model="form.modelId" /></el-form-item>
        <el-form-item :label="t('models.productKey')" required><el-input v-model="form.productKey" /></el-form-item>
        <el-form-item :label="t('models.modelVersion')"><el-input v-model="form.modelVersion" /></el-form-item>
        <el-form-item :label="t('models.schemaVersion')"><el-input v-model="form.schemaVersion" /></el-form-item>
        <el-form-item :label="t('models.properties')">
          <el-input v-model="form.properties" type="textarea" :rows="6" class="mono" />
        </el-form-item>
        <el-form-item :label="t('models.events')">
          <el-input v-model="form.events" type="textarea" :rows="4" class="mono" />
        </el-form-item>
        <el-form-item :label="t('models.services')">
          <el-input v-model="form.services" type="textarea" :rows="4" class="mono" />
        </el-form-item>
      </el-form>
      <div class="muted">{{ t('models.specHint') }}</div>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createModel">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="760px">
      <pre class="json-block">{{ pretty(detail) }}</pre>
    </el-dialog>

    <el-dialog v-model="versionsDialog" :title="t('models.versions')" width="900px">
      <el-table v-loading="loading" :data="versions" size="small" border>
        <el-table-column prop="modelVersion" :label="t('common.version')" width="130" />
        <el-table-column prop="schemaVersion" :label="t('models.schemaVersion')" width="140" />
        <el-table-column :label="t('common.status')" width="120">
          <template #default="{ row }">
            <el-tag :type="row.status === 'PUBLISHED' ? 'success' : 'info'" size="small">{{ row.status }}</el-tag>
          </template>
        </el-table-column>
        <el-table-column :label="t('models.publishedAt')" width="180">
          <template #default="{ row }">{{ formatTime(row.publishedAt) }}</template>
        </el-table-column>
        <el-table-column :label="t('common.actions')" width="120">
          <template #default="{ row }">
            <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.view') }}</el-button>
          </template>
        </el-table-column>
      </el-table>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type {
  ModelDefinition,
  ModelEvent,
  ModelProperty,
  ModelService,
} from '@/api/types'
import { formatTime, parseJson, pretty } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<ModelDefinition[]>([])
const versions = ref<ModelDefinition[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const saving = ref(false)
const createDialog = ref(false)
const detailDialog = ref(false)
const versionsDialog = ref(false)
const detail = ref<unknown>(null)
const form = reactive({
  modelId: '',
  productKey: '',
  modelVersion: '1.0.0',
  schemaVersion: '1.0.0',
  properties: '[]',
  events: '[]',
  services: '[]',
})

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await governanceApi.listModels({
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

function openCreate(): void {
  Object.assign(form, {
    modelId: '',
    productKey: '',
    modelVersion: '1.0.0',
    schemaVersion: '1.0.0',
    properties: '[]',
    events: '[]',
    services: '[]',
  })
  createDialog.value = true
}

async function createModel(): Promise<void> {
  if (!form.modelId.trim() || !form.productKey.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  let properties: ModelProperty[]
  let events: ModelEvent[]
  let services: ModelService[]
  try {
    properties = parseJson<ModelProperty[]>(form.properties, [])
    events = parseJson<ModelEvent[]>(form.events, [])
    services = parseJson<ModelService[]>(form.services, [])
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    await governanceApi.createModel({
      modelId: form.modelId.trim(),
      productKey: form.productKey.trim(),
      modelVersion: form.modelVersion.trim() || '1.0.0',
      schemaVersion: form.schemaVersion.trim() || '1.0.0',
      properties,
      events,
      services,
    })
    createDialog.value = false
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function publish(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('models.publish'), t('models.publishConfirm'))
    saving.value = true
    await governanceApi.publishModel(row.modelId, { definitionId: row.definitionId })
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  } finally {
    saving.value = false
  }
}

function showDetail(row: any): void {
  detail.value = row
  detailDialog.value = true
}

async function remove(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), t('models.deleteConfirm'))
    await governanceApi.deleteModel(row.modelId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function showVersions(row: any): Promise<void> {
  versionsDialog.value = true
  loading.value = true
  try {
    versions.value = (await governanceApi.listModelVersions(row.modelId)).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

onMounted(() => void load(true))
</script>
