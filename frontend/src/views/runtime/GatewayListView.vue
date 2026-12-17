<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('gateways.title') }}</h2>
      <div style="display: flex; gap: 8px">
        <el-button size="small" @click="load(true)">{{ t('common.refresh') }}</el-button>
        <el-button v-perm="'gateway:write'" size="small" type="primary" @click="openCreate">
          {{ t('common.create') }}
        </el-button>
      </div>
    </div>

    <div class="toolbar">
      <el-select v-model="filters.protocol" clearable :placeholder="t('gateways.protocol')" style="width: 160px">
        <el-option v-for="item in PROTOCOLS" :key="item" :label="item" :value="item" />
      </el-select>
      <el-select v-model="filters.status" clearable :placeholder="t('gateways.status')" style="width: 160px">
        <el-option v-for="item in STATUSES" :key="item" :label="item" :value="item" />
      </el-select>
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="reset">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="name" :label="t('gateways.name')" min-width="160" />
      <el-table-column :label="t('gateways.protocol')" width="120">
        <template #default="{ row }">
          <el-tag size="small" effect="plain">{{ row.protocol }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('gateways.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="statusType(row.status)" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('gateways.health')" width="150">
        <template #default="{ row }">
          <el-tag :type="healthType(healthOf(row.gatewayId))" size="small">
            {{ healthOf(row.gatewayId)?.status ?? '-' }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('gateways.connections')" width="100">
        <template #default="{ row }">{{ healthOf(row.gatewayId)?.connections ?? 0 }}</template>
      </el-table-column>
      <el-table-column :label="t('gateways.lastError')" min-width="180">
        <template #default="{ row }">
          <span class="muted">{{ row.lastError || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="300" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="openDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'gateway:write'" link type="primary" size="small" @click="openEdit(row)">
            {{ t('common.edit') }}
          </el-button>
          <el-button
            v-if="isStoppable(row.status)"
            v-perm="'gateway:control'"
            link
            type="danger"
            size="small"
            @click="stop(row)"
          >
            {{ t('gateways.stop') }}
          </el-button>
          <el-button
            v-else
            v-perm="'gateway:control'"
            link
            type="success"
            size="small"
            @click="start(row)"
          >
            {{ t('gateways.start') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <div class="pager">
      <el-button v-if="nextCursor" size="small" :loading="loading" @click="load(false)">
        {{ t('common.loadMore') }}
      </el-button>
    </div>

    <el-dialog v-model="dialog" :title="editing ? t('gateways.editTitle') : t('gateways.createTitle')" width="640px">
      <el-form label-width="150px">
        <el-form-item :label="t('gateways.name')" required>
          <el-input v-model="form.name" />
        </el-form-item>
        <el-form-item :label="t('gateways.protocol')" required>
          <el-select v-model="form.protocol" :disabled="editing" style="width: 100%" @change="applyConfigTemplate">
            <el-option v-for="item in PROTOCOLS" :key="item" :label="item" :value="item" />
          </el-select>
          <div v-if="editing" class="muted">{{ t('gateways.protocolImmutable') }}</div>
        </el-form-item>
        <el-form-item :label="t('gateways.description')">
          <el-input v-model="form.description" />
        </el-form-item>
        <el-form-item :label="t('gateways.config')">
          <el-input v-model="form.config" type="textarea" :rows="10" class="mono" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="dialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="save">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { gatewayApi } from '@/api/gateway'
import type { Gateway, GatewayHealth } from '@/api/types'
import { formatTime, parseJson } from '@/utils/format'

const { t } = useI18n()
const router = useRouter()

const PROTOCOLS = ['MQTT', 'HTTP', 'TCP', 'MODBUS', 'OPCUA', 'SIP']
const STATUSES = ['STOPPED', 'STARTING', 'RUNNING', 'DEGRADED', 'FAILED']

const items = ref<Gateway[]>([])
const nextCursor = ref<string | null>(null)
const health = ref<Record<string, GatewayHealth>>({})
const loading = ref(false)
const saving = ref(false)
const dialog = ref(false)
const editing = ref(false)
const editingId = ref('')
const filters = reactive({ protocol: '', status: '' })
const form = reactive({ name: '', protocol: 'MQTT', description: '', config: '{}' })

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (status === 'RUNNING') return 'success'
  if (status === 'STARTING') return 'primary'
  if (status === 'DEGRADED' || status === 'FAILED') return 'danger'
  return 'info'
}

function healthType(value?: GatewayHealth): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  const state = value?.status
  if (state === 'CONNECTED' || state === 'RUNNING') return 'success'
  if (state === 'CONNECTING') return 'primary'
  if (state === 'DEGRADED') return 'warning'
  if (state === 'FAILED' || state === 'ERROR') return 'danger'
  return 'info'
}

function healthOf(gatewayId: string): GatewayHealth | undefined {
  return health.value[gatewayId]
}

function isStoppable(status: string): boolean {
  return ['RUNNING', 'STARTING', 'DEGRADED', 'FAILED'].includes(status)
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await gatewayApi.listGateways({
      protocol: filters.protocol || undefined,
      status: filters.status || undefined,
      cursor: reset ? undefined : nextCursor.value ?? undefined,
      limit: 20,
    })
    items.value = reset ? page.items : [...items.value, ...page.items]
    nextCursor.value = page.nextCursor
    await loadHealth(items.value)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

async function loadHealth(rows: Gateway[]): Promise<void> {
  const entries = await Promise.all(
    rows.map(async (row) => {
      try {
        return [row.gatewayId, await gatewayApi.gatewayHealth(row.gatewayId)] as const
      } catch {
        return null
      }
    }),
  )
  const next: Record<string, GatewayHealth> = {}
  for (const entry of entries) {
    if (entry) next[entry[0]] = entry[1]
  }
  health.value = next
}

function reset(): void {
  filters.protocol = ''
  filters.status = ''
  void load(true)
}

function openCreate(): void {
  editing.value = false
  editingId.value = ''
  Object.assign(form, { name: '', protocol: 'MQTT', description: '', config: '{}' })
  applyConfigTemplate()
  dialog.value = true
}

function openEdit(row: any): void {
  editing.value = true
  editingId.value = row.gatewayId
  Object.assign(form, {
    name: row.name,
    protocol: row.protocol,
    description: row.description ?? '',
    config: JSON.stringify(row.config ?? {}, null, 2),
  })
  dialog.value = true
}

function applyConfigTemplate(): void {
  if (form.config.trim() && form.config.trim() !== '{}') return
  form.config = JSON.stringify({ simulate: true }, null, 2)
}

async function save(): Promise<void> {
  if (!form.name.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  let config: Record<string, unknown>
  try {
    config = parseJson<Record<string, unknown>>(form.config, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    if (editing.value) {
      await gatewayApi.updateGateway(editingId.value, {
        name: form.name.trim(),
        description: form.description,
        config,
      })
    } else {
      await gatewayApi.createGateway({
        name: form.name.trim(),
        protocol: form.protocol,
        description: form.description,
        config,
      })
    }
    dialog.value = false
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function start(row: any): Promise<void> {
  try {
    await gatewayApi.startGateway(row.gatewayId)
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function stop(row: any): Promise<void> {
  try {
    await ElMessageBox.confirm(t('gateways.stopConfirm'), t('gateways.stop'), { type: 'warning' })
    await gatewayApi.stopGateway(row.gatewayId)
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function openDetail(row: any): void {
  void router.push(`/gateways/${row.gatewayId}`)
}

onMounted(() => void load(true))
</script>
