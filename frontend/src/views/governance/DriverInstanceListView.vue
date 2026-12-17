<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('driverInstances.title') }}</h2>
      <div style="display: flex; gap: 8px">
        <el-button size="small" @click="load(true)">{{ t('common.refresh') }}</el-button>
        <el-button v-perm="'driver:operate'" size="small" type="primary" @click="openStart">
          {{ t('driverInstances.start') }}
        </el-button>
      </div>
    </div>

    <div class="toolbar">
      <el-select v-model="state" clearable :placeholder="t('driverInstances.state')" style="width: 160px">
        <el-option v-for="item in STATES" :key="item" :label="item" :value="item" />
      </el-select>
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="reset">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('driverInstances.instanceId')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.instanceId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('driverInstances.driver')" min-width="240">
        <template #default="{ row }"><span class="mono">{{ row.driverId }}</span></template>
      </el-table-column>
      <el-table-column prop="version" :label="t('common.version')" width="110" />
      <el-table-column prop="cellId" :label="t('driverInstances.cellId')" width="110" />
      <el-table-column :label="t('driverInstances.state')" width="120">
        <template #default="{ row }">
          <el-tag :type="stateType(row.state)" size="small">{{ row.state }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('driverInstances.circuit')" width="120">
        <template #default="{ row }">{{ circuitOf(row) }}</template>
      </el-table-column>
      <el-table-column prop="restartCount" :label="t('driverInstances.restarts')" width="100" />
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="240" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="openDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button
            v-if="isActive(row.state)"
            v-perm="'driver:operate'"
            link
            type="warning"
            size="small"
            @click="restart(row)"
          >
            {{ t('driverInstances.restart') }}
          </el-button>
          <el-button
            v-if="isActive(row.state)"
            v-perm="'driver:operate'"
            link
            type="danger"
            size="small"
            @click="stop(row)"
          >
            {{ t('driverInstances.stop') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-dialog v-model="startDialog" :title="t('driverInstances.startTitle')" width="640px">
      <el-form label-width="170px">
        <el-form-item :label="t('driverInstances.driver')" required>
          <el-select v-model="startForm.driverId" filterable :placeholder="t('driverInstances.driverPlaceholder')" style="width: 100%">
            <el-option
              v-for="item in drivers"
              :key="item.driverId"
              :label="`${item.driverKey} (${item.protocol})`"
              :value="item.driverId"
            />
          </el-select>
        </el-form-item>
        <el-form-item :label="t('driverInstances.version')">
          <el-input v-model="startForm.version" placeholder="1.0.0" />
        </el-form-item>
        <el-form-item :label="t('driverInstances.cellId')">
          <el-input v-model="startForm.cellId" placeholder="cell-a" />
        </el-form-item>
        <el-form-item :label="t('driverInstances.startConfig')">
          <el-input v-model="startForm.config" type="textarea" :rows="8" class="mono" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="startDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="startInstance">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { Driver, DriverInstance } from '@/api/types'
import { formatTime, parseJson } from '@/utils/format'

const { t } = useI18n()
const router = useRouter()

const STATES = ['STARTING', 'RUNNING', 'DEGRADED', 'RESTARTING', 'OPEN', 'STOPPED', 'FAILED']

const items = ref<DriverInstance[]>([])
const drivers = ref<Driver[]>([])
const loading = ref(false)
const saving = ref(false)
const state = ref('')
const startDialog = ref(false)
const startForm = reactive({ driverId: '', version: '', cellId: '', config: '{"version": "1"}' })

function stateType(value: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (value === 'RUNNING') return 'success'
  if (value === 'STARTING' || value === 'RESTARTING') return 'primary'
  if (value === 'DEGRADED' || value === 'OPEN') return 'danger'
  if (value === 'FAILED') return 'danger'
  return 'info'
}

function circuitOf(row: any): string {
  const health = row.lastHealth ?? {}
  return String(health.circuitState ?? health.circuit_state ?? '-')
}

function isActive(value: string): boolean {
  return !['STOPPED', 'FAILED'].includes(value)
}

async function load(reset: boolean): Promise<void> {
  void reset
  loading.value = true
  try {
    const page = await governanceApi.listDriverInstances({
      state: state.value || undefined,
      limit: 100,
    })
    items.value = page.items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function reset(): void {
  state.value = ''
  void load(true)
}

async function openStart(): Promise<void> {
  startForm.driverId = ''
  startForm.version = ''
  startForm.cellId = ''
  startForm.config = '{"version": "1"}'
  startDialog.value = true
  try {
    drivers.value = (await governanceApi.listDrivers({ limit: 100 })).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

async function startInstance(): Promise<void> {
  if (!startForm.driverId) {
    ElMessage.warning(t('common.required'))
    return
  }
  let config: Record<string, unknown>
  try {
    config = parseJson<Record<string, unknown>>(startForm.config, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    const instance = await governanceApi.startDriverInstance(startForm.driverId, {
      version: startForm.version.trim() || null,
      cellId: startForm.cellId.trim() || null,
      config,
    })
    startDialog.value = false
    ElMessage.success(t('common.success'))
    await router.push(`/driver-instances/${instance.instanceId}`)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function stop(row: any): Promise<void> {
  try {
    await ElMessageBox.confirm(t('driverInstances.stopConfirm'), t('driverInstances.stop'), { type: 'warning' })
    await governanceApi.stopDriverInstance(row.instanceId)
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function restart(row: any): Promise<void> {
  try {
    await ElMessageBox.confirm(t('driverInstances.restartConfirm'), t('driverInstances.restart'), { type: 'warning' })
    await governanceApi.restartDriverInstance(row.instanceId)
    ElMessage.success(t('common.success'))
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function openDetail(row: any): void {
  void router.push(`/driver-instances/${row.instanceId}`)
}

onMounted(() => void load(true))
</script>
