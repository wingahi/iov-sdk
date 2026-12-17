<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('alarms.title') }}</h2>
      <el-button size="small" @click="load">{{ t('common.refresh') }}</el-button>
    </div>

    <div class="toolbar">
      <el-input v-model="filters.deviceId" clearable :placeholder="t('alarms.deviceId')" style="width: 300px" />
      <el-select v-model="filters.state" clearable :placeholder="t('alarms.state')" style="width: 150px">
        <el-option v-for="item in STATES" :key="item" :label="item" :value="item" />
      </el-select>
      <el-select v-model="filters.level" clearable :placeholder="t('alarms.level')" style="width: 140px">
        <el-option v-for="item in LEVELS" :key="item" :label="item" :value="item" />
      </el-select>
      <el-date-picker
        v-model="range"
        type="datetimerange"
        :start-placeholder="t('common.from')"
        :end-placeholder="t('common.to')"
      />
      <el-button type="primary" size="small" @click="load">{{ t('common.search') }}</el-button>
      <el-button size="small" @click="reset">{{ t('common.reset') }}</el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('alarms.level')" width="110">
        <template #default="{ row }">
          <el-tag :type="levelType(row.level)" size="small">{{ row.level }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="code" :label="t('alarms.code')" min-width="160" />
      <el-table-column :label="t('alarms.device')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.deviceId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('alarms.state')" width="130">
        <template #default="{ row }">
          <el-tag :type="stateType(row.state)" size="small">{{ row.state }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column prop="count" :label="t('alarms.count')" width="80" />
      <el-table-column :label="t('alarms.firstSeen')" width="180">
        <template #default="{ row }">{{ formatTime(row.firstSeen) }}</template>
      </el-table-column>
      <el-table-column :label="t('alarms.lastSeen')" width="180">
        <template #default="{ row }">{{ formatTime(row.lastSeen) }}</template>
      </el-table-column>
      <el-table-column :label="t('alarms.until')" width="180">
        <template #default="{ row }">{{ formatTime(row.suppressedUntil) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="240" fixed="right">
        <template #default="{ row }">
          <el-button v-perm="'alarm:write'" link type="primary" size="small" @click="ack(row)">
            {{ t('alarms.ack') }}
          </el-button>
          <el-button v-perm="'alarm:write'" link type="warning" size="small" @click="openSilence(row)">
            {{ t('alarms.silence') }}
          </el-button>
          <el-button v-perm="'alarm:write'" link type="danger" size="small" @click="clear(row)">
            {{ t('alarms.clear') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-dialog v-model="silenceDialog" :title="t('alarms.silence')" width="480px">
      <el-form label-width="140px">
        <el-form-item :label="t('alarms.until')" required>
          <el-date-picker
            v-model="silenceUntil"
            type="datetime"
            format="YYYY-MM-DD HH:mm:ss"
            time-format="HH:mm:ss"
            :default-time="defaultSilenceTime"
            style="width: 100%"
          />
          <div class="muted">{{ t('alarms.silenceHint') }}</div>
        </el-form-item>
        <el-form-item :label="t('common.reason')" required>
          <el-input v-model="silenceReason" type="textarea" :rows="3" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="silenceDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="silence">{{ t('common.confirm') }}</el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { runtimeApi } from '@/api/runtime'
import type { Alarm } from '@/api/types'
import { formatTime, toIso } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const STATES = ['ACTIVE', 'ACKED', 'SUPPRESSED', 'CLEARED']
const LEVELS = ['critical', 'major', 'minor', 'warning', 'info']

const items = ref<Alarm[]>([])
const loading = ref(false)
const saving = ref(false)
const filters = reactive({ deviceId: '', state: '', level: '' })
const range = ref<[Date, Date] | null>(null)
const silenceDialog = ref(false)
const silenceUntil = ref<Date | null>(null)
const defaultSilenceTime = ref(new Date(Date.now() + 60 * 60 * 1000))
const silenceReason = ref('')
const silenceTarget = ref<Alarm | null>(null)

function levelType(level: string): 'danger' | 'warning' | 'info' | 'primary' {
  if (level === 'critical') return 'danger'
  if (level === 'major' || level === 'minor') return 'warning'
  if (level === 'warning') return 'primary'
  return 'info'
}

function stateType(state: string): 'success' | 'warning' | 'danger' | 'info' {
  if (state === 'CLEARED') return 'success'
  if (state === 'SUPPRESSED') return 'info'
  if (state === 'ACKED') return 'warning'
  return 'danger'
}

async function load(): Promise<void> {
  loading.value = true
  try {
    const page = await runtimeApi.listAlarms({
      deviceId: filters.deviceId.trim() || undefined,
      state: filters.state || undefined,
      level: filters.level || undefined,
      from: range.value ? toIso(range.value[0]) : undefined,
      to: range.value ? toIso(range.value[1]) : undefined,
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
  filters.deviceId = ''
  filters.state = ''
  filters.level = ''
  range.value = null
  void load()
}

async function ack(row: any): Promise<void> {
  try {
    await ElMessageBox.confirm(`${row.code} (${row.deviceId})`, t('alarms.ack'), { type: 'info' })
    await runtimeApi.patchAlarm(row.alarmId, { action: 'ack' })
    ElMessage.success(t('common.success'))
    await load()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

function openSilence(row: any): void {
  silenceTarget.value = row
  silenceUntil.value = null
  defaultSilenceTime.value = new Date(Date.now() + 60 * 60 * 1000)
  silenceReason.value = ''
  silenceDialog.value = true
}

async function silence(): Promise<void> {
  if (!silenceTarget.value || !silenceUntil.value || !silenceReason.value.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    await runtimeApi.patchAlarm(silenceTarget.value.alarmId, {
      action: 'silence',
      reason: silenceReason.value.trim(),
      until: toIso(silenceUntil.value) ?? null,
    })
    silenceDialog.value = false
    ElMessage.success(t('common.success'))
    await load()
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function clear(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('alarms.clear'), `${row.code} (${row.deviceId})`)
    await runtimeApi.patchAlarm(row.alarmId, { action: 'clear', reason })
    ElMessage.success(t('common.success'))
    await load()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load())
</script>
