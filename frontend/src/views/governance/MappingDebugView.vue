<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="router.push('/mappings')">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ t('mappingDebug.title') }}</h2>
        <el-tag v-if="mapping" size="small">{{ mapping.mappingKey }} @ {{ mapping.mappingVersion }}</el-tag>
      </div>
      <el-button size="small" type="primary" :loading="validating" :disabled="!mapping" @click="validate">
        {{ t('mappingDebug.validate') }}
      </el-button>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-row :gutter="16">
      <el-col :span="12">
        <el-card shadow="never">
          <template #header>
            <div style="display: flex; justify-content: space-between; align-items: center">
              <span>{{ t('mappingDebug.input') }}</span>
              <el-button size="small" @click="parse">{{ t('common.parse') }}</el-button>
            </div>
          </template>
          <el-input v-model="rawText" type="textarea" :rows="14" class="mono" />
          <div v-if="parseError" class="muted" style="color: #f56c6c; margin-top: 8px">{{ parseError }}</div>
        </el-card>
      </el-col>
      <el-col :span="12">
        <el-card shadow="never">
          <template #header>{{ t('mappingDebug.rules') }}</template>
          <el-table :data="mapping?.rules ?? []" size="small" border>
            <el-table-column :label="t('mappings.ruleIndex')" type="index" width="50" />
            <el-table-column prop="source" :label="t('mappings.source')" min-width="150" />
            <el-table-column prop="target" :label="t('mappings.target')" min-width="130" />
            <el-table-column :label="t('mappings.transform')" min-width="120">
              <template #default="{ row }">{{ row.transform || '-' }}</template>
            </el-table-column>
            <el-table-column :label="t('mappings.unit')" width="80">
              <template #default="{ row }">{{ row.unit || '-' }}</template>
            </el-table-column>
          </el-table>
        </el-card>
      </el-col>
    </el-row>

    <el-card shadow="never" style="margin-top: 16px">
      <template #header>
        <div style="display: flex; justify-content: space-between; align-items: center">
          <span>{{ t('mappingDebug.extracted') }}</span>
          <span class="muted">{{ t('mappingDebug.hint') }}</span>
        </div>
      </template>
      <el-table :data="extracted" size="small" border>
        <el-table-column prop="source" :label="t('mappings.source')" min-width="180" />
        <el-table-column prop="target" :label="t('mappingDebug.target')" min-width="160" />
        <el-table-column :label="t('mappingDebug.value')" min-width="220">
          <template #default="{ row }"><span class="mono">{{ row.value }}</span></template>
        </el-table-column>
        <el-table-column prop="note" :label="t('mappingDebug.note')" min-width="180" />
      </el-table>
    </el-card>

    <el-card v-if="validation" shadow="never" style="margin-top: 16px">
      <template #header>{{ t('mappingDebug.validateResult') }}</template>
      <el-alert
        :title="validation.valid ? t('mappings.validateOk') : t('mappings.validateFail')"
        :type="validation.valid ? 'success' : 'error'"
        show-icon
        :closable="false"
      />
      <div v-if="validation.targets.length" style="margin-top: 8px">
        targets: <span class="mono">{{ validation.targets.join(', ') }}</span>
      </div>
      <pre v-if="validation.errors.length" class="json-block">{{ pretty(validation.errors) }}</pre>
    </el-card>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { Mapping, MappingValidation } from '@/api/types'
import { pretty } from '@/utils/format'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const mappingId = String(route.params.mappingId ?? '')
const modelId = String(route.query.modelId ?? '')

const mapping = ref<Mapping | null>(null)
const rawText = ref('{}')
const parsedPayload = ref<unknown>(null)
const parseError = ref('')
const error = ref('')
const validating = ref(false)
const validation = ref<MappingValidation | null>(null)

interface ExtractedRow {
  source: string
  target: string
  value: string
  note: string
}

function resolvePath(payload: unknown, source: string): unknown {
  const path = source.replace(/^\$\.?/, '')
  if (!path) return payload
  const tokens: Array<string | number> = []
  const pattern = /([^.[\]]+)|\[(\d+)\]/g
  let match: RegExpExecArray | null
  while ((match = pattern.exec(path)) !== null) {
    tokens.push(match[1] !== undefined ? match[1] : Number(match[2]))
  }
  let current: unknown = payload
  for (const token of tokens) {
    if (current === null || current === undefined) return undefined
    if (typeof token === 'number') {
      if (!Array.isArray(current)) return undefined
      current = current[token]
    } else {
      if (typeof current !== 'object') return undefined
      current = (current as Record<string, unknown>)[token]
    }
  }
  return current
}

const extracted = computed<ExtractedRow[]>(() => {
  if (!mapping.value || parsedPayload.value === null) return []
  return mapping.value.rules.map((rule) => {
    const value = resolvePath(parsedPayload.value, rule.source)
    const notes = [rule.transform, rule.unit, rule.lookup].filter((item) => item)
    return {
      source: rule.source,
      target: rule.target,
      value: value === undefined ? '-' : typeof value === 'object' ? JSON.stringify(value) : String(value),
      note: notes.join(' · ') || '-',
    }
  })
})

function parse(): void {
  parseError.value = ''
  try {
    parsedPayload.value = JSON.parse(rawText.value)
  } catch (err) {
    parsedPayload.value = null
    parseError.value = (err as Error).message
  }
}

async function loadMapping(): Promise<void> {
  try {
    const page = await governanceApi.listMappings({
      modelId: modelId || undefined,
      limit: 100,
    })
    mapping.value = page.items.find((item) => item.mappingId === mappingId) ?? null
    if (!mapping.value) {
      error.value = `${t('common.noData')}: ${mappingId}`
    }
  } catch (err) {
    error.value = (err as Error).message
  }
}

async function validate(): Promise<void> {
  validating.value = true
  try {
    validation.value = await governanceApi.validateMapping(mappingId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    validating.value = false
  }
}

onMounted(() => {
  parse()
  void loadMapping()
})
</script>
