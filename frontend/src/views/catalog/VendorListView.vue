<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('vendors.title') }}</h2>
      <el-button v-perm="'vendor:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column prop="name" :label="t('common.name')" min-width="180" />
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.vendorId }}</span></template>
      </el-table-column>
      <el-table-column prop="contact" :label="t('vendors.contact')" min-width="140" />
      <el-table-column prop="sdkVersion" :label="t('vendors.sdkVersion')" width="130" />
      <el-table-column :label="t('vendors.protocols')" min-width="200">
        <template #default="{ row }">
          <el-tag v-for="item in row.protocols" :key="item" size="small" style="margin-right: 4px">
            {{ item }}
          </el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="150" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'vendor:delete'" link type="danger" size="small" @click="remove(row)">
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

    <el-dialog v-model="createDialog" :title="t('vendors.createTitle')" width="640px">
      <el-form label-width="140px">
        <el-form-item :label="t('common.name')" required><el-input v-model="form.name" /></el-form-item>
        <el-form-item :label="t('vendors.contact')"><el-input v-model="form.contact" /></el-form-item>
        <el-form-item :label="t('vendors.sdkVersion')"><el-input v-model="form.sdkVersion" /></el-form-item>
        <el-form-item :label="t('vendors.licenseTerms')">
          <el-input v-model="form.licenseTerms" type="textarea" :rows="3" />
        </el-form-item>
        <el-form-item :label="t('vendors.protocols')"><el-input v-model="form.protocols" /></el-form-item>
        <el-form-item :label="t('vendors.compatibility')">
          <el-input v-model="form.compatibility" type="textarea" :rows="4" class="mono" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createVendor">{{ t('common.save') }}</el-button>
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
import type { Vendor } from '@/api/types'
import { formatTime, parseJson, pretty, splitList } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<Vendor[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const saving = ref(false)
const createDialog = ref(false)
const detailDialog = ref(false)
const detail = ref<unknown>(null)
const form = reactive({
  name: '',
  contact: '',
  sdkVersion: '',
  licenseTerms: '',
  protocols: '',
  compatibility: '{}',
})

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await catalogApi.listVendors({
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
    name: '',
    contact: '',
    sdkVersion: '',
    licenseTerms: '',
    protocols: '',
    compatibility: '{}',
  })
  createDialog.value = true
}

async function createVendor(): Promise<void> {
  if (!form.name.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  let compatibility: Record<string, unknown>
  try {
    compatibility = parseJson<Record<string, unknown>>(form.compatibility, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    await catalogApi.createVendor({
      name: form.name.trim(),
      contact: form.contact.trim() || undefined,
      sdkVersion: form.sdkVersion.trim() || undefined,
      licenseTerms: form.licenseTerms.trim() || undefined,
      protocols: splitList(form.protocols),
      compatibility,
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
    const reason = await requireReason(t('common.delete'), t('vendors.deleteConfirm'))
    await catalogApi.deleteVendor(row.vendorId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load(true))
</script>
