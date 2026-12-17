<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('mappings.title') }}</h2>
      <el-button v-perm="'mapping:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <div class="toolbar">
      <el-input v-model="modelIdFilter" clearable :placeholder="t('mappings.modelId')" style="width: 300px" />
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="resetFilters">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="mappingKey" :label="t('mappings.key')" min-width="180" />
      <el-table-column prop="mappingVersion" :label="t('mappings.version')" width="120" />
      <el-table-column prop="modelId" :label="t('mappings.modelId')" min-width="180" />
      <el-table-column :label="t('mappings.scopeType')" width="120">
        <template #default="{ row }">
          <el-tag size="small">{{ row.scope?.type }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('common.status')" width="110">
        <template #default="{ row }">
          <el-tag :type="row.status === 'PUBLISHED' ? 'success' : 'info'" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('mappings.rules')" width="90">
        <template #default="{ row }">{{ row.rules?.length ?? 0 }}</template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="320" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="openDebug(row)">{{ t('mappings.debug') }}</el-button>
          <el-button v-perm="'mapping:write'" link type="primary" size="small" @click="openEdit(row)">
            {{ t('common.edit') }}
          </el-button>
          <el-button v-perm="'mapping:write'" link type="primary" size="small" @click="validate(row)">
            {{ t('common.validate') }}
          </el-button>
          <el-button
            v-if="row.status === 'DRAFT'"
            v-perm="'mapping:write'"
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

    <el-dialog
      v-model="editDialog"
      :title="editingId ? t('mappings.editTitle') : t('mappings.createTitle')"
      width="920px"
    >
      <el-form label-width="150px">
        <el-form-item :label="t('mappings.key')" required><el-input v-model="form.mappingKey" /></el-form-item>
        <el-form-item :label="t('mappings.version')" required>
          <el-input v-model="form.mappingVersion" />
          <span class="muted" style="margin-left: 8px">{{ t('mappings.copyVersion') }}</span>
        </el-form-item>
        <el-form-item :label="t('mappings.modelId')" required><el-input v-model="form.modelId" /></el-form-item>
        <el-form-item :label="t('mappings.scopeType')">
          <el-select v-model="form.scopeType" style="width: 200px">
            <el-option label="device" value="device" />
            <el-option label="model" value="model" />
            <el-option label="tenant" value="tenant" />
          </el-select>
        </el-form-item>
        <el-form-item v-if="form.scopeType === 'device'" :label="t('mappings.scopeDeviceId')" required>
          <el-input v-model="form.scopeDeviceId" placeholder="uuid" />
        </el-form-item>
        <el-form-item v-if="form.scopeType === 'model'" :label="t('mappings.scopeModelId')" required>
          <el-input v-model="form.scopeModelId" />
        </el-form-item>
      </el-form>

      <el-divider content-position="left">{{ t('mappings.rules') }}</el-divider>
      <el-table :data="form.rules" size="small" border>
        <el-table-column :label="t('mappings.ruleIndex')" type="index" width="60" />
        <el-table-column :label="t('mappings.source')" min-width="180">
          <template #default="{ row }"><el-input v-model="row.source" placeholder="$.temperature" /></template>
        </el-table-column>
        <el-table-column :label="t('mappings.target')" min-width="150">
          <template #default="{ row }"><el-input v-model="row.target" /></template>
        </el-table-column>
        <el-table-column :label="t('mappings.transform')" min-width="140">
          <template #default="{ row }"><el-input v-model="row.transform" /></template>
        </el-table-column>
        <el-table-column :label="t('mappings.unit')" width="100">
          <template #default="{ row }"><el-input v-model="row.unit" /></template>
        </el-table-column>
        <el-table-column :label="t('mappings.lookup')" width="120">
          <template #default="{ row }"><el-input v-model="row.lookup" /></template>
        </el-table-column>
        <el-table-column :label="t('mappings.enumMap')" min-width="180">
          <template #default="{ row }"><el-input v-model="row.enumText" class="mono" /></template>
        </el-table-column>
        <el-table-column :label="t('common.actions')" width="80">
          <template #default="{ $index }">
            <el-button link type="danger" size="small" @click="form.rules.splice($index, 1)">
              {{ t('common.delete') }}
            </el-button>
          </template>
        </el-table-column>
      </el-table>
      <el-button size="small" style="margin-top: 8px" @click="addRule">{{ t('mappings.addRule') }}</el-button>

      <template #footer>
        <el-button @click="editDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button :loading="saving" @click="validateForm">{{ t('common.validate') }}</el-button>
        <el-button type="primary" :loading="saving" @click="save">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { Mapping, MappingCreate, MappingRule, MappingScopeType } from '@/api/types'
import { formatTime, parseJson } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()
const router = useRouter()

interface RuleForm {
  source: string
  target: string
  transform: string
  unit: string
  lookup: string
  enumText: string
}

const items = ref<Mapping[]>([])
const nextCursor = ref<string | null>(null)
const modelIdFilter = ref('')
const loading = ref(false)
const saving = ref(false)
const editDialog = ref(false)
const editingId = ref<string | null>(null)
const form = reactive({
  mappingKey: '',
  mappingVersion: '1.0.0',
  modelId: '',
  scopeType: 'device' as MappingScopeType,
  scopeDeviceId: '',
  scopeModelId: '',
  rules: [] as RuleForm[],
})

function emptyRule(): RuleForm {
  return { source: '', target: '', transform: '', unit: '', lookup: '', enumText: '{}' }
}

function addRule(): void {
  form.rules.push(emptyRule())
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await governanceApi.listMappings({
      modelId: modelIdFilter.value.trim() || undefined,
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

function resetFilters(): void {
  modelIdFilter.value = ''
  void load(true)
}

function buildPayload(): MappingCreate | null {
  if (!form.mappingKey.trim() || !form.mappingVersion.trim() || !form.modelId.trim()) {
    ElMessage.warning(t('common.required'))
    return null
  }
  if (form.scopeType === 'device' && !form.scopeDeviceId.trim()) {
    ElMessage.warning(t('common.required'))
    return null
  }
  if (form.scopeType === 'model' && !form.scopeModelId.trim()) {
    ElMessage.warning(t('common.required'))
    return null
  }
  if (form.rules.length === 0) {
    ElMessage.warning(t('common.required'))
    return null
  }
  const rules: MappingRule[] = []
  for (const rule of form.rules) {
    if (!rule.source.trim() || !rule.target.trim()) {
      ElMessage.warning(t('common.required'))
      return null
    }
    let enumMap: Record<string, string> | undefined
    try {
      const parsed = parseJson<Record<string, string>>(rule.enumText, {})
      enumMap = Object.keys(parsed).length > 0 ? parsed : undefined
    } catch {
      ElMessage.error(t('common.jsonInvalid'))
      return null
    }
    rules.push({
      source: rule.source.trim(),
      target: rule.target.trim(),
      transform: rule.transform.trim() || null,
      unit: rule.unit.trim() || null,
      lookup: rule.lookup.trim() || null,
      enum: enumMap ?? null,
    })
  }
  return {
    mappingKey: form.mappingKey.trim(),
    mappingVersion: form.mappingVersion.trim(),
    modelId: form.modelId.trim(),
    scope: {
      type: form.scopeType,
      deviceId: form.scopeType === 'device' ? form.scopeDeviceId.trim() : null,
      modelId: form.scopeType === 'model' ? form.scopeModelId.trim() : null,
    },
    rules,
  }
}

function openCreate(): void {
  Object.assign(form, {
    mappingKey: '',
    mappingVersion: '1.0.0',
    modelId: modelIdFilter.value.trim(),
    scopeType: 'device',
    scopeDeviceId: '',
    scopeModelId: '',
    rules: [emptyRule()],
  })
  editingId.value = null
  editDialog.value = true
}

function bumpVersion(version: string): string {
  const parts = version.split('.')
  if (parts.length === 3 && parts.every((item) => /^\d+$/.test(item))) {
    return `${parts[0]}.${parts[1]}.${Number(parts[2]) + 1}`
  }
  return version
}

function openEdit(row: any): void {
  editingId.value = row.mappingId
  Object.assign(form, {
    mappingKey: row.mappingKey,
    mappingVersion: bumpVersion(row.mappingVersion),
    modelId: row.modelId,
    scopeType: row.scope.type,
    scopeDeviceId: row.scope.deviceId ?? '',
    scopeModelId: row.scope.modelId ?? '',
    rules: row.rules.map((rule: any) => ({
      source: rule.source,
      target: rule.target,
      transform: rule.transform ?? '',
      unit: rule.unit ?? '',
      lookup: rule.lookup ?? '',
      enumText: JSON.stringify(rule.enum ?? {}, null, 0),
    })),
  })
  editDialog.value = true
}

async function validateForm(): Promise<void> {
  const payload = buildPayload()
  if (!payload) return
  saving.value = true
  try {
    const result = await governanceApi.validateMappingPayload(payload)
    if (result.valid) {
      ElMessage.success(`${t('mappings.validateOk')}: ${result.targets.join(', ')}`)
    } else {
      ElMessage.error(`${t('mappings.validateFail')}: ${JSON.stringify(result.errors)}`)
    }
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function save(): Promise<void> {
  const payload = buildPayload()
  if (!payload) return
  saving.value = true
  try {
    if (editingId.value) {
      await governanceApi.updateMapping(editingId.value, payload)
    } else {
      await governanceApi.createMapping(payload)
    }
    editDialog.value = false
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function validate(row: any): Promise<void> {
  try {
    const result = await governanceApi.validateMapping(row.mappingId)
    if (result.valid) {
      ElMessage.success(`${t('mappings.validateOk')}: ${result.targets.join(', ')}`)
    } else {
      ElMessage.error(`${t('mappings.validateFail')}: ${JSON.stringify(result.errors)}`)
    }
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function remove(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), t('mappings.deleteDraftOnly'))
    await governanceApi.deleteMapping(row.mappingId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function openDebug(row: any): void {
  void router.push({
    name: 'mapping-debug',
    params: { mappingId: row.mappingId },
    query: { modelId: row.modelId },
  })
}

onMounted(() => void load(true))
</script>
