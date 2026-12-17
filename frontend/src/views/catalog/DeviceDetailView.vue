<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="router.push('/devices')">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ device?.deviceKey ?? deviceId }}</h2>
        <el-tag v-if="device" :type="statusType(device.status)" size="small">{{ device.status }}</el-tag>
      </div>
      <div style="display: flex; gap: 8px">
        <el-button v-perm="'device:write'" size="small" @click="openEdit">{{ t('deviceDetail.edit') }}</el-button>
        <el-button v-perm="'device:write'" size="small" @click="openReplace">
          {{ t('deviceDetail.replace') }}
        </el-button>
        <el-button v-perm="'device:delete'" size="small" type="danger" plain @click="removeDevice">
          {{ t('deviceDetail.delete') }}
        </el-button>
      </div>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-tabs v-model="activeTab" @tab-change="onTabChange">
      <el-tab-pane :label="t('deviceDetail.overview')" name="overview">
        <el-card v-loading="loading" shadow="never">
          <div class="toolbar" style="justify-content: flex-end; margin-bottom: 8px">
            <el-button size="small" @click="testConnectivity">{{ t('deviceDetail.connectivity') }}</el-button>
          </div>
          <el-descriptions :column="2" border size="small">
            <el-descriptions-item :label="t('common.id')">
              <span class="mono">{{ device?.deviceId ?? deviceId }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('devices.key')">{{ device?.deviceKey ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.tenant')">
              <span class="mono">{{ device?.tenantId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('devices.status')">{{ device?.status ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.driver')">
              <span class="mono">{{ device?.driverId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('devices.model')">
              <span class="mono">{{ device?.modelId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('devices.mapping')">
              <span class="mono">{{ device?.mappingId ?? '-' }}</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('devices.cellId')">{{ device?.cellId ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.epoch')">{{ device?.epoch ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.firmware')">{{ device?.firmwareVersion ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.location')">{{ device?.installLocation ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.ip')">{{ device?.ip ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.contact')">{{ device?.contact ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.tags')">
              <el-tag v-for="(value, key) in device?.labels ?? {}" :key="key" size="small" style="margin-right: 6px">
                {{ key }}={{ value }}
              </el-tag>
              <span v-if="!device || Object.keys(device.labels ?? {}).length === 0">-</span>
            </el-descriptions-item>
            <el-descriptions-item :label="t('common.createdAt')">{{ formatTime(device?.createdAt) }}</el-descriptions-item>
            <el-descriptions-item :label="t('common.updatedAt')">{{ formatTime(device?.updatedAt) }}</el-descriptions-item>
          </el-descriptions>
          <div v-if="device?.replacedBy" class="muted" style="margin-top: 12px">
            replacedBy: <span class="mono">{{ device.replacedBy }}</span> @ {{ formatTime(device.replacedAt) }}
          </div>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('deviceDetail.properties')" name="properties">
        <el-card shadow="never">
          <div style="display: flex; justify-content: space-between; margin-bottom: 12px">
            <span class="muted">{{ t('deviceDetail.noProperties') }}</span>
            <div style="display: flex; gap: 8px">
              <el-button v-perm="'property:read'" size="small" :loading="loading" @click="loadProperties">
                {{ t('deviceDetail.readProperties') }}
              </el-button>
              <el-button v-perm="'property:write'" size="small" type="primary" @click="writeDialog = true">
                {{ t('deviceDetail.writeProperties') }}
              </el-button>
            </div>
          </div>
          <div v-if="properties" class="muted" style="margin-bottom: 8px">
            modelVersion: {{ properties.modelVersion ?? '-' }} · epoch: {{ properties.epoch }}
          </div>
          <pre class="json-block">{{ pretty(properties?.values ?? {}) }}</pre>
        </el-card>
      </el-tab-pane>

      <el-tab-pane :label="t('deviceDetail.events')" name="events">
        <div class="toolbar">
          <el-select v-model="eventType" clearable :placeholder="t('deviceDetail.eventType')" style="width: 180px">
            <el-option v-for="item in EVENT_TYPES" :key="item" :label="item" :value="item" />
          </el-select>
          <el-date-picker
            v-model="eventRange"
            type="datetimerange"
            :start-placeholder="t('common.from')"
            :end-placeholder="t('common.to')"
          />
          <el-button size="small" type="primary" @click="loadEvents">{{ t('common.search') }}</el-button>
        </div>
        <el-alert
          v-if="events?.partial"
          :title="`${t('deviceDetail.partial')}: ${(events.uncoveredCells ?? []).join(', ')}`"
          type="warning"
          show-icon
          :closable="false"
          style="margin-bottom: 12px"
        />
        <el-table v-loading="loading" :data="events?.items ?? []" stripe size="small" border>
          <el-table-column type="expand">
            <template #default="{ row }">
              <pre class="json-block">{{ pretty(row.payload) }}</pre>
            </template>
          </el-table-column>
          <el-table-column prop="eventKey" :label="t('alarms.code')" min-width="160" />
          <el-table-column prop="eventType" :label="t('common.type')" width="140" />
          <el-table-column :label="t('alarms.level')" width="110">
            <template #default="{ row }">
              <el-tag :type="levelType(row.level)" size="small">{{ row.level }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column :label="t('common.createdAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.deviceTs) }}</template>
          </el-table-column>
          <el-table-column :label="t('deviceDetail.payload')" min-width="260">
            <template #default="{ row }">
              <span class="mono">{{ JSON.stringify(row.payload) }}</span>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>

      <el-tab-pane :label="t('deviceDetail.commands')" name="commands">
        <div class="toolbar">
          <el-button size="small" type="primary" @click="loadCommands">{{ t('common.refresh') }}</el-button>
          <el-button v-perm="'command:send'" size="small" type="primary" plain @click="openCommand">
            {{ t('deviceDetail.send') }}
          </el-button>
        </div>
        <el-table v-loading="loading" :data="commands" stripe size="small" border>
          <el-table-column :label="t('common.id')" min-width="280">
            <template #default="{ row }"><span class="mono">{{ row.commandId }}</span></template>
          </el-table-column>
          <el-table-column prop="service" :label="t('deviceDetail.service')" width="160" />
          <el-table-column :label="t('common.status')" width="130">
            <template #default="{ row }">
              <el-tag :type="commandType(row.state)" size="small">{{ row.state }}</el-tag>
            </template>
          </el-table-column>
          <el-table-column prop="attempt" label="attempt" width="90" />
          <el-table-column :label="t('common.createdAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
          </el-table-column>
          <el-table-column :label="t('deviceDetail.timeout')" width="170">
            <template #default="{ row }">{{ formatTime(row.expiresAt) }}</template>
          </el-table-column>
          <el-table-column :label="t('common.actions')" width="200" fixed="right">
            <template #default="{ row }">
              <el-button
                v-perm="'command:read'"
                link
                type="primary"
                size="small"
                @click="router.push(`/commands/${row.commandId}`)"
              >
                {{ t('commandDetail.replyDetailShort') }}
              </el-button>
              <el-button
                v-perm="'command:cancel'"
                link
                type="danger"
                size="small"
                :disabled="isTerminal(row.state)"
                @click="cancelCommand(row)"
              >
                {{ t('deviceDetail.cancel') }}
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>

      <el-tab-pane :label="t('deviceDetail.tags')" name="tags">
        <div class="toolbar">
          <el-button v-perm="'tag:write'" size="small" type="primary" @click="tagDialog = true">
            {{ t('devices.addTag') }}
          </el-button>
        </div>
        <el-table v-loading="loading" :data="tags" stripe size="small" border>
          <el-table-column prop="key" :label="t('devices.tagKey')" min-width="200" />
          <el-table-column prop="value" :label="t('devices.tagValue')" min-width="260" />
          <el-table-column :label="t('common.actions')" width="140" fixed="right">
            <template #default="{ row }">
              <el-button v-perm="'tag:write'" link type="primary" size="small" @click="openTagEdit(row)">
                {{ t('common.edit') }}
              </el-button>
              <el-button v-perm="'tag:write'" link type="danger" size="small" @click="deleteTag(row)">
                {{ t('common.delete') }}
              </el-button>
            </template>
          </el-table-column>
        </el-table>
      </el-tab-pane>

      <el-tab-pane :label="t('deviceDetail.versions')" name="versions">
        <el-card shadow="never">
          <el-descriptions v-if="versions" :column="1" border size="small">
            <el-descriptions-item :label="t('devices.driver')">{{ versions.driverVersion ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.model')">{{ versions.modelVersion ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.mapping')">{{ versions.mappingVersion ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('devices.firmware')">{{ versions.firmwareVersion ?? '-' }}</el-descriptions-item>
            <el-descriptions-item :label="t('configs.title')">{{ versions.configVersion ?? '-' }}</el-descriptions-item>
          </el-descriptions>
          <el-empty v-else :description="t('common.noData')" />
        </el-card>
      </el-tab-pane>
    </el-tabs>

    <el-dialog v-model="editDialog" :title="t('deviceDetail.edit')" width="640px">
      <el-form label-width="150px">
        <el-form-item :label="t('devices.key')"><el-input v-model="editForm.deviceKey" /></el-form-item>
        <el-form-item :label="t('devices.driver')"><el-input v-model="editForm.driverId" /></el-form-item>
        <el-form-item :label="t('devices.model')"><el-input v-model="editForm.modelId" /></el-form-item>
        <el-form-item :label="t('devices.mapping')"><el-input v-model="editForm.mappingId" /></el-form-item>
        <el-form-item :label="t('devices.firmware')"><el-input v-model="editForm.firmwareVersion" /></el-form-item>
        <el-form-item :label="t('devices.location')"><el-input v-model="editForm.installLocation" /></el-form-item>
        <el-form-item :label="t('devices.ip')"><el-input v-model="editForm.ip" /></el-form-item>
        <el-form-item :label="t('devices.contact')"><el-input v-model="editForm.contact" /></el-form-item>
      </el-form>
      <div class="muted">{{ t('deviceDetail.ifMatchHint') }}</div>
      <template #footer>
        <el-button @click="editDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="saveEdit">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="replaceDialog" :title="t('deviceDetail.replace')" width="560px">
      <el-form label-width="150px">
        <el-form-item :label="t('devices.newDeviceId')"><el-input v-model="replaceForm.newDeviceId" /></el-form-item>
        <el-form-item :label="t('devices.driver')"><el-input v-model="replaceForm.driverId" /></el-form-item>
        <el-form-item :label="t('devices.model')"><el-input v-model="replaceForm.modelId" /></el-form-item>
        <el-form-item :label="t('devices.mapping')"><el-input v-model="replaceForm.mappingId" /></el-form-item>
        <el-form-item :label="t('devices.firmware')"><el-input v-model="replaceForm.firmwareVersion" /></el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="replaceDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="replaceDevice">{{ t('common.confirm') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="writeDialog" :title="t('deviceDetail.send')" width="560px">
      <el-form label-width="140px">
        <el-form-item :label="t('deviceDetail.params')">
          <el-input v-model="writeForm.values" type="textarea" :rows="8" class="mono" />
        </el-form-item>
        <el-form-item :label="t('deviceDetail.idempotencyKey')">
          <el-input v-model="writeForm.idempotencyKey" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="writeDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="writeProperties">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="commandDialog" :title="t('deviceDetail.send')" width="600px">
      <el-form label-width="150px">
        <el-form-item :label="t('deviceDetail.service')" required>
          <el-input v-model="commandForm.service" />
        </el-form-item>
        <el-form-item :label="t('deviceDetail.params')">
          <el-input v-model="commandForm.params" type="textarea" :rows="6" class="mono" />
        </el-form-item>
        <el-form-item :label="t('deviceDetail.timeout')">
          <el-input-number v-model="commandForm.timeoutMs" :min="1" :max="600000" />
        </el-form-item>
        <el-form-item :label="t('deviceDetail.idempotencyKey')">
          <el-input v-model="commandForm.idempotencyKey" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="commandDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="sendCommand">{{ t('common.submit') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="tagDialog" :title="t('devices.addTag')" width="480px">
      <el-form label-width="110px">
        <el-form-item :label="t('devices.tagKey')" required><el-input v-model="tagForm.key" /></el-form-item>
        <el-form-item :label="t('devices.tagValue')" required><el-input v-model="tagForm.value" /></el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="tagDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="addTag">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="tagEditDialog" :title="t('devices.editTag')" width="480px">
      <el-form label-width="110px">
        <el-form-item :label="t('devices.tagKey')"><el-input :model-value="tagEditForm.key" disabled /></el-form-item>
        <el-form-item :label="t('devices.tagValue')" required>
          <el-input v-model="tagEditForm.value" />
        </el-form-item>
      </el-form>
      <template #footer>
        <el-button @click="tagEditDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="saveTagEdit">{{ t('common.save') }}</el-button>
      </template>
    </el-dialog>

    <el-dialog v-model="connectivityDialog" :title="t('deviceDetail.connectivityResult')" width="560px">
      <pre class="json-block">{{ pretty(connectivity) }}</pre>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, reactive, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage, ElMessageBox } from 'element-plus'
import { catalogApi } from '@/api/catalog'
import { runtimeApi } from '@/api/runtime'
import { systemApi } from '@/api/system'
import type {
  Command,
  Device,
  DeviceTag,
  DeviceUpdate,
  DeviceVersions,
  EventList,
  PropertyRead,
} from '@/api/types'
import { formatTime, parseJson, pretty, toIso } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const deviceId = String(route.params.deviceId ?? '')
const EVENT_TYPES = ['telemetry', 'event', 'alarm', 'lifecycle', 'command_reply', 'raw_ingested']
const TERMINAL_STATES = ['SUCCEEDED', 'REJECTED', 'FAILED', 'EXPIRED', 'TIMEOUT', 'CANCELED']

const device = ref<Device | null>(null)
const properties = ref<PropertyRead | null>(null)
const events = ref<EventList | null>(null)
const commands = ref<Command[]>([])
const tags = ref<DeviceTag[]>([])
const versions = ref<DeviceVersions | null>(null)
const loading = ref(false)
const saving = ref(false)
const error = ref('')
const activeTab = ref('overview')

const eventType = ref('')
const eventRange = ref<[Date, Date] | null>(null)

const editDialog = ref(false)
const replaceDialog = ref(false)
const writeDialog = ref(false)
const commandDialog = ref(false)
const tagDialog = ref(false)
const tagEditDialog = ref(false)
const connectivityDialog = ref(false)
const connectivity = ref<unknown>(null)

const editForm = reactive({
  deviceKey: '',
  driverId: '',
  modelId: '',
  mappingId: '',
  firmwareVersion: '',
  installLocation: '',
  ip: '',
  contact: '',
})
const replaceForm = reactive({
  newDeviceId: '',
  driverId: '',
  modelId: '',
  mappingId: '',
  firmwareVersion: '',
})
const writeForm = reactive({ values: '{}', idempotencyKey: '' })
const commandForm = reactive({ service: '', params: '{}', timeoutMs: 5000, idempotencyKey: '' })
const tagForm = reactive({ key: '', value: '' })
const tagEditForm = reactive({ key: '', value: '' })

function statusType(status: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (status === 'ACTIVE') return 'success'
  if (status === 'DEGRADED' || status === 'MIGRATING') return 'warning'
  if (status === 'OFFLINE' || status === 'RETIRED') return 'danger'
  return 'info'
}

function levelType(level: string): 'danger' | 'warning' | 'info' | 'primary' {
  if (level === 'critical') return 'danger'
  if (level === 'major' || level === 'minor') return 'warning'
  if (level === 'warning') return 'primary'
  return 'info'
}

function commandType(state: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (state === 'SUCCEEDED') return 'success'
  if (state === 'FAILED' || state === 'REJECTED' || state === 'TIMEOUT' || state === 'EXPIRED') return 'danger'
  if (state === 'RUNNING' || state === 'ACKED' || state === 'SENT') return 'primary'
  if (state === 'CANCELED') return 'info'
  return 'warning'
}

function isTerminal(state: string): boolean {
  return TERMINAL_STATES.includes(state)
}

async function loadDevice(): Promise<void> {
  loading.value = true
  error.value = ''
  try {
    device.value = await catalogApi.getDevice(deviceId)
  } catch (err) {
    error.value = (err as Error).message
  } finally {
    loading.value = false
  }
}

async function loadProperties(): Promise<void> {
  loading.value = true
  try {
    properties.value = await runtimeApi.readProperties(deviceId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

async function loadEvents(): Promise<void> {
  loading.value = true
  try {
    events.value = await runtimeApi.listEvents(deviceId, {
      eventType: eventType.value || undefined,
      from: eventRange.value ? toIso(eventRange.value[0]) : undefined,
      to: eventRange.value ? toIso(eventRange.value[1]) : undefined,
      limit: 50,
    })
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

async function loadCommands(): Promise<void> {
  loading.value = true
  try {
    commands.value = (await runtimeApi.listCommands(deviceId, { limit: 20 })).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

async function loadTags(): Promise<void> {
  loading.value = true
  try {
    tags.value = await catalogApi.listTags(deviceId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

async function loadVersions(): Promise<void> {
  loading.value = true
  try {
    versions.value = await catalogApi.versions(deviceId)
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function onTabChange(name: string | number): void {
  const tab = String(name)
  if (tab === 'commands') void loadCommands()
  if (tab === 'tags') void loadTags()
  if (tab === 'versions') void loadVersions()
  if (tab === 'events') void loadEvents()
  if (tab === 'properties' && !properties.value) void loadProperties()
}

function openEdit(): void {
  if (!device.value) return
  Object.assign(editForm, {
    deviceKey: device.value.deviceKey,
    driverId: device.value.driverId,
    modelId: device.value.modelId,
    mappingId: device.value.mappingId ?? '',
    firmwareVersion: device.value.firmwareVersion ?? '',
    installLocation: device.value.installLocation ?? '',
    ip: device.value.ip ?? '',
    contact: device.value.contact ?? '',
  })
  editDialog.value = true
}

async function saveEdit(): Promise<void> {
  if (!device.value) return
  const payload: DeviceUpdate = {}
  if (editForm.deviceKey.trim()) payload.deviceKey = editForm.deviceKey.trim()
  if (editForm.driverId.trim()) payload.driverId = editForm.driverId.trim()
  if (editForm.modelId.trim()) payload.modelId = editForm.modelId.trim()
  if (editForm.mappingId.trim()) payload.mappingId = editForm.mappingId.trim()
  if (editForm.firmwareVersion.trim()) payload.firmwareVersion = editForm.firmwareVersion.trim()
  if (editForm.installLocation.trim()) payload.installLocation = editForm.installLocation.trim()
  if (editForm.ip.trim()) payload.ip = editForm.ip.trim()
  if (editForm.contact.trim()) payload.contact = editForm.contact.trim()
  saving.value = true
  try {
    device.value = await catalogApi.updateDevice(deviceId, payload, device.value.epoch)
    editDialog.value = false
    ElMessage.success(t('devices.updated'))
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

function openReplace(): void {
  Object.assign(replaceForm, {
    newDeviceId: '',
    driverId: '',
    modelId: '',
    mappingId: '',
    firmwareVersion: '',
  })
  replaceDialog.value = true
}

async function replaceDevice(): Promise<void> {
  try {
    const reason = await requireReason(t('deviceDetail.replace'), t('devices.deleteDesc'))
    saving.value = true
    await catalogApi.replaceDevice(deviceId, {
      newDeviceId: replaceForm.newDeviceId.trim() || undefined,
      driverId: replaceForm.driverId.trim() || null,
      modelId: replaceForm.modelId.trim() || null,
      mappingId: replaceForm.mappingId.trim() || null,
      firmwareVersion: replaceForm.firmwareVersion.trim() || null,
      reason,
    })
    replaceDialog.value = false
    ElMessage.success(t('deviceDetail.replaced'))
    await loadDevice()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  } finally {
    saving.value = false
  }
}

async function removeDevice(): Promise<void> {
  try {
    const reason = await requireReason(t('devices.deleteTitle'), t('devices.deleteDesc'))
    await catalogApi.deleteDevice(deviceId)
    ElMessage.success(`${t('deviceDetail.deleted')} (${reason})`)
    await router.push('/devices')
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function writeProperties(): Promise<void> {
  let values: Record<string, unknown>
  try {
    values = parseJson<Record<string, unknown>>(writeForm.values, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  if (Object.keys(values).length === 0) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    const command = await runtimeApi.writeProperties(
      deviceId,
      values,
      writeForm.idempotencyKey.trim() || undefined,
    )
    ElMessage.success(`${t('common.success')}: ${command.commandId}`)
    writeDialog.value = false
    await loadCommands()
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

function openCommand(): void {
  Object.assign(commandForm, { service: '', params: '{}', timeoutMs: 5000, idempotencyKey: '' })
  commandDialog.value = true
}

async function sendCommand(): Promise<void> {
  if (!commandForm.service.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  let params: Record<string, unknown>
  try {
    params = parseJson<Record<string, unknown>>(commandForm.params, {})
  } catch {
    ElMessage.error(t('common.jsonInvalid'))
    return
  }
  saving.value = true
  try {
    const command = await runtimeApi.createCommand(deviceId, {
      service: commandForm.service.trim(),
      params,
      timeoutMs: commandForm.timeoutMs,
      idempotencyKey: commandForm.idempotencyKey.trim() || null,
    })
    ElMessage.success(`${t('common.success')}: ${command.commandId}`)
    commandDialog.value = false
    await loadCommands()
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function cancelCommand(command: any): Promise<void> {
  try {
    await ElMessageBox.confirm(t('deviceDetail.cancel'), t('common.confirm'), { type: 'warning' })
    await runtimeApi.cancelCommand(deviceId, command.commandId)
    ElMessage.success(t('common.success'))
    await loadCommands()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function addTag(): Promise<void> {
  if (!tagForm.key.trim() || !tagForm.value.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    tags.value = await catalogApi.addTag(deviceId, { key: tagForm.key.trim(), value: tagForm.value.trim() })
    tagDialog.value = false
    ElMessage.success(t('common.success'))
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

function openTagEdit(row: any): void {
  tagEditForm.key = row.key
  tagEditForm.value = row.value
  tagEditDialog.value = true
}

async function saveTagEdit(): Promise<void> {
  if (!tagEditForm.value.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  saving.value = true
  try {
    tags.value = await catalogApi.updateTag(deviceId, tagEditForm.key, tagEditForm.value.trim())
    tagEditDialog.value = false
    ElMessage.success(t('common.success'))
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    saving.value = false
  }
}

async function deleteTag(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), t('devices.deleteTagConfirm'))
    tags.value = await catalogApi.deleteTag(deviceId, row.key)
    ElMessage.success(`${t('common.success')} (${reason})`)
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

async function testConnectivity(): Promise<void> {
  try {
    connectivity.value = await systemApi.connectionAddress({ deviceId })
    connectivityDialog.value = true
  } catch (err) {
    ElMessage.error((err as Error).message)
  }
}

onMounted(async () => {
  await loadDevice()
  void loadTags()
  void loadCommands()
})
</script>
