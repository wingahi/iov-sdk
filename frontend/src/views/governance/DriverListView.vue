<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('drivers.title') }}</h2>
      <el-button v-perm="'driver:write'" size="small" type="primary" @click="openRegister">
        {{ t('common.create') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.driverId }}</span></template>
      </el-table-column>
      <el-table-column prop="driverKey" :label="t('devices.key')" min-width="160" />
      <el-table-column prop="protocol" :label="t('drivers.protocol')" width="120" />
      <el-table-column prop="currentVersion" :label="t('drivers.currentVersion')" width="140" />
      <el-table-column :label="t('drivers.versions')" width="100">
        <template #default="{ row }">{{ row.versions?.length ?? 0 }}</template>
      </el-table-column>
      <el-table-column :label="t('common.updatedAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.updatedAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="280" fixed="right">
        <template #default="{ row }">
          <el-button link type="primary" size="small" @click="showDetail(row)">{{ t('common.detail') }}</el-button>
          <el-button v-perm="'driver:upgrade'" link type="primary" size="small" @click="openUpgrade(row)">
            {{ t('common.upgrade') }}
          </el-button>
          <el-button v-perm="'driver:upgrade'" link type="warning" size="small" @click="rollback(row)">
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

    <el-dialog v-model="registerDialog" :title="t('drivers.registerTitle')" width="760px">
      <el-input v-model="manifestText" type="textarea" :rows="18" class="mono" />
      <div class="muted" style="margin-top: 8px">
        runtime 必须为 oci:// 镜像；signature 由平台调用外部验证器校验。
      </div>
      <template #footer>
        <el-button @click="registerDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="register">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="detailDialog" :title="t('common.detail')" width="720px">
      <pre class="json-block">{{ pretty(detail) }}</pre>
    </el-dialog>

    <el-dialog v-model="upgradeDialog" :title="t('drivers.upgradeTitle')" width="520px">
      <el-form label-width="150px">
        <el-form-item :label="t('common.version')" required>
          <el-input v-model="upgradeForm.version" placeholder="1.0.1" />
        </el-form-item>
        <el-form-item :label="t('drivers.percent')">
          <el-input-number v-model="upgradeForm.percent" :min="1" :max="100" />
        </el-form-item>
      </el-form>
      <div class="muted">{{ t('drivers.grayHint') }}</div>
      <template #footer>
        <el-button @click="upgradeDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="upgrade">{{ t('common.upgrade') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { governanceApi } from '@/api/governance'
import type { Driver, DriverManifest } from '@/api/types'
import { formatTime, parseJson, pretty } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<Driver[]>([])
const nextCursor = ref<string | null>(null)
const loading = ref(false)
const saving = ref(false)
const registerDialog = ref(false)
const detailDialog = ref(false)
const upgradeDialog = ref(false)
const detail = ref<unknown>(null)
const upgradeTarget = ref<Driver | null>(null)
const manifestText = ref('')
const upgradeForm = reactive({ version: '', percent: 1 })

function manifestTemplate(): string {
  return JSON.stringify(
    {
      driverId: '',
      version: '1.0.0',
      protocol: '',
      entrypoint: '',
      runtime: 'oci://',
      ipcVersion: '1',
      resources: { cpu: '0.5', memory: '512Mi' },
      network: { allow: [] },
      deviceAccess: { serial: [], usb: [] },
      compatibility: { platform: '*', models: [] },
      signature: { alg: 'cosign', value: '' },
    },
    null,
    2,
  )
}

async function load(reset: boolean): Promise<void> {
  loading.value = true
  try {
    const page = await governanceApi.listDrivers({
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

function openRegister(): void {
  manifestText.value = manifestTemplate()
  registerDialog.value = true
}

async function register(): Promise<void> {
  let manifest: DriverManifest
  try {
    manifest = parseJson<DriverManifest>(manifestText.value, {} as DriverManifest)
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    await governanceApi.registerDriver(manifest)
    registerDialog.value = false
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

function openUpgrade(row: any): void {
  upgradeTarget.value = row
  upgradeForm.version = row.currentVersion ?? ''
  upgradeForm.percent = 1
  upgradeDialog.value = true
}

async function upgrade(): Promise<void> {
  if (!upgradeTarget.value || !upgradeForm.version.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    await governanceApi.upgradeDriver(upgradeTarget.value.driverId, {
      version: upgradeForm.version.trim(),
      percent: upgradeForm.percent,
    })
    upgradeDialog.value = false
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
    const reason = await requireReason(t('drivers.rollbackTitle'), t('drivers.rollbackConfirm'))
    await governanceApi.rollbackDriver(row.driverId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load(true)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load(true))
</script>
