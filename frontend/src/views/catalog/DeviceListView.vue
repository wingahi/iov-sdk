<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('devices.title') }}</h2>
      <div style="display: flex; gap: 8px">
        <el-button v-perm="'device_import:write'" size="small" @click="importDialog = true">
          {{ t('common.import') }}
        </el-button>
        <el-button v-perm="'device_export:read'" size="small" @click="exportDevices">
          {{ t('common.export') }}
        </el-button>
        <el-button v-perm="'device:write'" size="small" type="primary" @click="openCreate">
          {{ t('common.create') }}
        </el-button>
      </div>
    </div>

    <div class="toolbar">
      <el-select v-model="filters.status" clearable :placeholder="t('devices.status')" style="width: 160px">
        <el-option v-for="status in STATUSES" :key="status" :label="status" :value="status" />
      </el-select>
      <el-input v-model="filters.siteId" clearable :placeholder="t('devices.siteId')" style="width: 220px" />
      <el-input v-model="filters.cellId" clearable :placeholder="t('devices.cellId')" style="width: 160px" />
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="resetFilters">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="deviceKey" :label="t('devices.key')" min-width="150" />
      <el-table-column :label="t('common.id')" min-width="300">
        <template #default="{ row }">
          <span class="mono">{{ row.deviceId }}</span>
          <el-button link type="primary" size="small" @click="copy(row.deviceId)">
            {{ t('common.copy') }}
          </el-button>
        </template>
      </el-table-column>
      <el-table-column :label="t('devices.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="statusType(row.status)" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="cellId" :label="t('devices.cellId')" width="100" />
      <el-table-column prop="epoch" :label="t('devices.epoch')" width="80" />
      <el-table-column prop="modelId" :label="t('devices.model')" min-width="260">
        <template #default="{ row }"><span class="mono">{{ row.modelId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="220" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="router.push(`/devices/${row.deviceId}`)">
            {{ t('common.detail') }}
          </el-button>
          <el-button v-perm="'device:delete'" link type="danger" size="small" @click="removeDevice(row)">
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

    <el-dialog v-model="createDialog" :title="t('devices.createTitle')" width="640px">
      <el-form label-width="140px">
        <el-form-item :label="t('devices.key')" required>
          <el-input v-model="form.deviceKey" />
        </el-form-item>
        <el-form-item :label="t('devices.driver')" required>
          <el-input v-model="form.driverId" placeholder="uuid" />
        </el-form-item>
        <el-form-item :label="t('devices.model')" required>
          <el-input v-model="form.modelId" placeholder="uuid" />
        </el-form-item>
        <el-form-item :label="t('devices.mapping')">
          <el-input v-model="form.mappingId" placeholder="uuid (optional)" />
        </el-form-item>
        <el-form-item :label="t('devices.siteId')">
          <el-input v-model="form.siteId" placeholder="uuid (optional)" />
        </el-form-item>
        <el-form-item :label="t('devices.firmware')">
          <el-input v-model="form.firmwareVersion" />
        </el-form-item>
        <el-form-item :label="t('devices.location')">
          <el-input v-model="form.installLocation" />
        </el-form-item>
        <el-form-item :label="t('devices.ip')">
          <el-input v-model="form.ip" />
        </el-form-item>
        <el-form-item :label="t('devices.contact')">
          <el-input v-model="form.contact" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createDevice">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="importDialog" :title="t('devices.importTitle')" width="640px">
      <el-input v-model="importText" type="textarea" :rows="10" class="mono" />
      <div class="muted" style="margin-top: 8px">{{ t('devices.importRows') }}</div>
      <template #footer>
        <el-button @click="importDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="importDevices">{{ t('common.import') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { catalogApi } from '@/api/catalog'
import type { Device } from '@/api/types'
import { formatTime, parseJson } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()
const router = useRouter()

const STATUSES = ['REGISTERED', 'ACTIVE', 'DEGRADED', 'OFFLINE', 'MIGRATING', 'RETIRED']

const items = ref<Device[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const saving = ref(false)
const filters = reactive({ status: '', siteId: '', cellId: '' })

const createDialog = ref(false)
const importDialog = ref(false)
const importText = ref('[]')
const form = reactive({
  deviceKey: '',
  driverId: '',
  modelId: '',
  mappingId: '',
  siteId: '',
  firmwareVersion: '',
  installLocation: '',
  ip: '',
  contact: '',
})

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (status === 'ACTIVE') return 'success'
  if (status === 'DEGRADED' || status === 'MIGRATING') return 'warning'
  if (status === 'OFFLINE' || status === 'RETIRED') return 'danger'
  return 'info'
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await catalogApi.listDevices({
      status: filters.status || undefined,
      siteId: filters.siteId || undefined,
      cellId: filters.cellId || undefined,
      cursor: reset ? undefined : nextCursor.value ?? undefined,
      limit: 20,
    })
    items.value = reset ? page.items : [...items.value, ...page.items]
    nextCursor.value = page.nextCursor
  } catch (error) {
    ElMessage.error((error as Error).message)
  } finally {
    loading.value = false
  }
}

function resetFilters(): void {
  filters.status = ''
  filters.siteId = ''
  filters.cellId = ''
  void load(true)
}

function openCreate(): void {
  Object.assign(form, {
    deviceKey: '',
    driverId: '',
    modelId: '',
    mappingId: '',
    siteId: '',
    firmwareVersion: '',
    installLocation: '',
    ip: '',
    contact: '',
  })
  createDialog.value = true
}

async function createDevice(): Promise<void> {
  if (!form.deviceKey.trim() || !form.driverId.trim() || !form.modelId.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    await catalogApi.createDevice({
      deviceKey: form.deviceKey.trim(),
      driverId: form.driverId.trim(),
      modelId: form.modelId.trim(),
      mappingId: form.mappingId.trim() || null,
      siteId: form.siteId.trim() || null,
      firmwareVersion: form.firmwareVersion || null,
      installLocation: form.installLocation || null,
      ip: form.ip || null,
      contact: form.contact || null,
    })
    ElMessage.success(t('common.success'))
    createDialog.value = false
    await load(true)
  } catch (error) {
    ElMessage.error((error as Error).message)
  } finally {
    saving.value = false
  }
}

async function importDevices(): Promise<void> {
  let rows: Array<Record<string, unknown>>
  try {
    rows = parseJson<Array<Record<string, unknown>>>(importText.value, [])
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    const task = await catalogApi.importDevices(rows)
    ElMessage.success(
      t('devices.importResult', {
        total: task.total,
        accepted: task.accepted,
        rejected: task.rejected,
      }),
    )
    importDialog.value = false
    await load(true)
  } catch (error) {
    ElMessage.error((error as Error).message)
  } finally {
    saving.value = false
  }
}

async function exportDevices(): Promise<void> {
  try {
    await catalogApi.exportDevices()
    ElMessage.success(t('devices.exportStarted'))
  } catch (error) {
    ElMessage.error((error as Error).message)
  }
}

async function removeDevice(device: any): Promise<void> {
  try {
    const reason = await requireReason(t('devices.deleteTitle'), t('devices.deleteDesc'))
    await catalogApi.deleteDevice(device.deviceId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (error) {
    if (error instanceof Error && error.message) ElMessage.error(error.message)
  }
}

async function copy(value: string): Promise<void> {
  try {
    await navigator.clipboard.writeText(value)
    ElMessage.success(t('common.copied'))
  } catch {
    ElMessage.warning(value)
  }
}

onMounted(() => void load(true))
</script>
