<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('deviceModels.title') }}</h2>
      <el-button v-perm="'device_model:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <div class="toolbar">
      <el-input v-model="vendorId" clearable :placeholder="t('deviceModels.vendor')" style="width: 300px" />
      <el-button type="primary" size="small" @click="load(true)">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="resetFilters">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="name" :label="t('common.name')" min-width="180" />
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.modelId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('deviceModels.vendor')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.vendorId }}</span></template>
      </el-table-column>
      <el-table-column prop="deviceType" :label="t('deviceModels.deviceType')" width="140" />
      <el-table-column prop="protocol" :label="t('deviceModels.protocol')" width="120" />
      <el-table-column prop="modelVersion" :label="t('common.version')" width="110" />
      <el-table-column :label="t('deviceModels.capabilities')" min-width="220">
        <template #default="{ row }">
          <el-tag v-for="item in row.capabilities" :key="item" size="small" style="margin-right: 4px">
            {{ item }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="firmwareRange" :label="t('deviceModels.firmwareRange')" width="150" />
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="150" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'device_model:delete'" link type="danger" size="small" @click="remove(row)">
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

    <el-dialog v-model="createDialog" :title="t('deviceModels.createTitle')" width="640px">
      <el-form label-width="150px">
        <el-form-item :label="t('deviceModels.vendor')" required>
          <div style="width: 100%">
            <el-select
              v-model="form.vendorId"
              filterable
              :loading="vendorsLoading"
              :placeholder="t('deviceModels.vendorPlaceholder')"
              style="width: 100%"
            >
              <el-option
                v-for="vendor in vendors"
                :key="vendor.vendorId"
                :label="`${vendor.name} (${vendor.vendorId})`"
                :value="vendor.vendorId"
              />
            </el-select>
            <div v-if="!vendorsLoading && vendors.length === 0" class="muted" style="margin-top: 4px">
              {{ t('deviceModels.vendorEmpty') }}
            </div>
          </div>
        </el-form-item>
        <el-form-item :label="t('common.name')" required><el-input v-model="form.name" /></el-form-item>
        <el-form-item :label="t('deviceModels.deviceType')" required><el-input v-model="form.deviceType" /></el-form-item>
        <el-form-item :label="t('deviceModels.protocol')" required><el-input v-model="form.protocol" /></el-form-item>
        <el-form-item :label="t('common.version')"><el-input v-model="form.modelVersion" /></el-form-item>
        <el-form-item :label="t('deviceModels.capabilities')"><el-input v-model="form.capabilities" /></el-form-item>
        <el-form-item :label="t('deviceModels.firmwareRange')"><el-input v-model="form.firmwareRange" /></el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createModel">{{ t('common.save') }}</el-button>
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
import { catalogApi } from '@/api/catalog'
import type { DeviceModel, Vendor } from '@/api/types'
import { formatTime, pretty, splitList } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<DeviceModel[]>([])
const vendors = ref<Vendor[]>([])
const nextCursor = ref<string | null>(null)
const vendorId = ref('')
const loading = ref(false)
const vendorsLoading = ref(false)
const saving = ref(false)
const createDialog = ref(false)
const detailDialog = ref(false)
const detail = ref<unknown>(null)
const form = reactive({
  vendorId: '',
  name: '',
  deviceType: '',
  protocol: '',
  modelVersion: '1.0.0',
  capabilities: '',
  firmwareRange: '',
})

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await catalogApi.listDeviceModels({
      vendorId: vendorId.value.trim() || undefined,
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
  vendorId.value = ''
  void load(true)
}

async function loadVendors(): Promise<void> {
  vendorsLoading.value = true
  try {
    vendors.value = (await catalogApi.listVendors({ limit: 100 })).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    vendorsLoading.value = false
  }
}

function openCreate(): void {
  Object.assign(form, {
    vendorId: '',
    name: '',
    deviceType: '',
    protocol: '',
    modelVersion: '1.0.0',
    capabilities: '',
    firmwareRange: '',
  })
  createDialog.value = true
  void loadVendors()
}

async function createModel(): Promise<void> {
  if (!form.vendorId.trim() || !form.name.trim() || !form.deviceType.trim() || !form.protocol.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    await catalogApi.createDeviceModel({
      vendorId: form.vendorId.trim(),
      name: form.name.trim(),
      deviceType: form.deviceType.trim(),
      protocol: form.protocol.trim(),
      modelVersion: form.modelVersion.trim() || '1.0.0',
      capabilities: splitList(form.capabilities),
      firmwareRange: form.firmwareRange.trim() || undefined,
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

function showDetail(row: any): void {
  detail.value = row
  detailDialog.value = true
}

async function remove(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), t('deviceModels.deleteConfirm'))
    await catalogApi.deleteDeviceModel(row.modelId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load(true))
</script>
