<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('tenants.title') }}</h2>
      <el-button v-perm="'tenant:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="name" :label="t('common.name')" min-width="180" />
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.tenantId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('common.status')" width="120">
        <template #default="{ row }">
          <el-tag :type="row.status === 'ACTIVE' ? 'success' : 'danger'" size="small">{{ row.status }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('tenants.quotas')" min-width="360">
        <template #default="{ row }">
          <span class="mono">
            devices={{ row.quotas?.devices }} · connections={{ row.quotas?.connections }} ·
            qps={{ row.quotas?.qps }} · storage={{ row.quotas?.storageBytes }} ·
            commands={{ row.quotas?.commands }}
          </span>
        </template>
      </el-table-column>
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="150" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'tenant:delete'" link type="danger" size="small" @click="remove(row)">
            {{ t('common.delete') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-dialog v-model="createDialog" :title="t('tenants.createTitle')" width="600px">
      <el-form label-width="140px">
        <el-form-item :label="t('common.name')" required><el-input v-model="form.name" /></el-form-item>
        <el-form-item :label="t('common.status')">
          <el-select v-model="form.status" style="width: 200px">
            <el-option :label="t('tenants.active')" value="ACTIVE" />
            <el-option :label="t('tenants.suspend')" value="SUSPENDED" />
          </el-select>
        </el-form-item>
        <el-divider content-position="left">{{ t('tenants.quotas') }}</el-divider>
        <el-form-item :label="t('tenants.devices')"><el-input-number v-model="form.devices" :min="0" /></el-form-item>
        <el-form-item :label="t('tenants.connections')"><el-input-number v-model="form.connections" :min="0" /></el-form-item>
        <el-form-item :label="t('tenants.qps')"><el-input-number v-model="form.qps" :min="0" /></el-form-item>
        <el-form-item :label="t('tenants.storage')"><el-input-number v-model="form.storageBytes" :min="0" /></el-form-item>
        <el-form-item :label="t('tenants.commands')"><el-input-number v-model="form.commands" :min="0" /></el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createTenant">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="640px">
      <pre class="json-block">{{ pretty(detail) }}</pre>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { adminApi } from '@/api/admin'
import type { Tenant } from '@/api/types'
import { formatTime, pretty } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<Tenant[]>([])
const loading = ref(false)
const saving = ref(false)
const createDialog = ref(false)
const detailDialog = ref(false)
const detail = ref<unknown>(null)
const form = reactive({
  name: '',
  status: 'ACTIVE' as 'ACTIVE' | 'SUSPENDED',
  devices: 1000,
  connections: 1200,
  qps: 1000,
  storageBytes: 50 * 1024 * 1024 * 1024,
  commands: 10000,
})

async function load(): Promise<void> {
  loading.value = true
  try {
    items.value = (await adminApi.listTenants()).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function openCreate(): void {
  Object.assign(form, {
    name: '',
    status: 'ACTIVE',
    devices: 1000,
    connections: 1200,
    qps: 1000,
    storageBytes: 50 * 1024 * 1024 * 1024,
    commands: 10000,
  })
  createDialog.value = true
}

async function createTenant(): Promise<void> {
  if (!form.name.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    await adminApi.createTenant({
      name: form.name.trim(),
      status: form.status,
      quotas: {
        devices: form.devices,
        connections: form.connections,
        qps: form.qps,
        storageBytes: form.storageBytes,
        commands: form.commands,
      },
    })
    createDialog.value = false
    ElMessage.success(t('common.success'))
    await load()
  } catch (err) {
    ElMessage.error((err as Error).message)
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
    const reason = await requireReason(t('common.delete'), t('tenants.deleteConfirm'))
    await adminApi.deleteTenant(row.tenantId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load())
</script>
