<template>
  <div class="page">
    <div class="page-header">
      <h2 class="page-title">{{ t('subscriptions.title') }}</h2>
      <el-button v-perm="'subscription:write'" size="small" type="primary" @click="openCreate">
        {{ t('common.create') }}
      </el-button>
    </div>

    <el-table v-loading="loading" :data="items" stripe size="small" border>
      <el-table-column :label="t('common.id')" min-width="280">
        <template #default="{ row }"><span class="mono">{{ row.subscriptionId }}</span></template>
      </el-table-column>
      <el-table-column :label="t('subscriptions.targetType')" width="120">
        <template #default="{ row }">
          <el-tag size="small">{{ row.target?.type }}</el-tag>
        </template>
      </el-table-column>
      <el-table-column :label="t('subscriptions.topic') + ' / ' + t('subscriptions.url')" min-width="260">
        <template #default="{ row }">
          <span class="mono">{{ row.target?.topic || row.target?.url || '-' }}</span>
        </template>
      </el-table-column>
      <el-table-column :label="t('subscriptions.filter')" min-width="320">
        <template #default="{ row }">
          <div class="mono">{{ filterText(row) }}</div>
        </template>
      </el-table-column>
      <el-table-column :label="t('common.createdAt')" width="180">
        <template #default="{ row }">{{ formatTime(row.createdAt) }}</template>
      </el-table-column>
      <el-table-column :label="t('common.actions')" width="110" fixed="right">
        <template #default="{ row }">
          <el-button v-perm="'subscription:write'" link type="danger" size="small" @click="remove(row)">
            {{ t('common.delete') }}
          </el-button>
        </template>
      </el-table-column>
    </el-table>

    <el-dialog v-model="createDialog" :title="t('subscriptions.createTitle')" width="680px">
      <el-form label-width="160px">
        <el-form-item :label="t('subscriptions.targetType')" required>
          <el-select
            :model-value="draft.targetType"
            style="width: 200px"
            @update:model-value="setField('targetType', $event)"
          >
            <el-option label="mqtt" value="mqtt" />
            <el-option label="webhook" value="webhook" />
          </el-select>
        </el-form-item>
        <el-form-item v-if="draft.targetType === 'mqtt'" :label="t('subscriptions.topic')" required>
          <el-input
            :model-value="draft.topic"
            placeholder="v1/{tenant}/+/+/event"
            @update:model-value="setField('topic', $event)"
          />
        </el-form-item>
        <el-form-item v-if="draft.targetType === 'webhook'" :label="t('subscriptions.url')" required>
          <el-input
            :model-value="draft.url"
            placeholder="https://"
            @update:model-value="setField('url', $event)"
          />
        </el-form-item>
        <el-form-item :label="t('subscriptions.secret')">
          <el-input
            :model-value="draft.secret"
            show-password
            @update:model-value="setField('secret', $event)"
          />
        </el-form-item>
        <el-divider content-position="left">{{ t('subscriptions.filter') }}</el-divider>
        <el-form-item :label="t('subscriptions.deviceTypes')">
          <el-input :model-value="draft.deviceTypes" @update:model-value="setField('deviceTypes', $event)" />
        </el-form-item>
        <el-form-item :label="t('subscriptions.siteIds')">
          <el-input :model-value="draft.siteIds" @update:model-value="setField('siteIds', $event)" />
        </el-form-item>
        <el-form-item :label="t('subscriptions.deviceIds')">
          <el-input :model-value="draft.deviceIds" @update:model-value="setField('deviceIds', $event)" />
        </el-form-item>
        <el-form-item :label="t('subscriptions.eventTypes')">
          <el-input :model-value="draft.eventTypes" @update:model-value="setField('eventTypes', $event)" />
        </el-form-item>
        <el-form-item :label="t('subscriptions.levels')">
          <el-input
            :model-value="draft.levels"
            placeholder="critical,major,minor"
            @update:model-value="setField('levels', $event)"
          />
        </el-form-item>
      </el-form>
      <div class="muted">{{ t('subscriptions.webhookNote') }}</div>
      <template #footer>
        <el-button @click="createDialog = false">{{ t('common.cancel') }}</el-button>
        <el-button type="primary" :loading="saving" @click="createSubscription">
          {{ t('common.save') }}
        </el-button>
      </template>
    </el-dialog>
  </div>
</template>

<script setup lang="ts">
import { onMounted, ref } from 'vue'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { runtimeApi } from '@/api/runtime'
import type { AlertLevel, Subscription, SubscriptionFilter } from '@/api/types'
import { formatTime, splitList } from '@/utils/format'
import { requireReason } from '@/utils/confirm'

const { t } = useI18n()

const items = ref<Subscription[]>([])
const loading = ref(false)
const saving = ref(false)
const createDialog = ref(false)
const draft = ref({
  targetType: 'mqtt',
  topic: '',
  url: '',
  secret: '',
  deviceTypes: '',
  siteIds: '',
  deviceIds: '',
  eventTypes: '',
  levels: '',
})

type DraftKey =
  | 'targetType'
  | 'topic'
  | 'url'
  | 'secret'
  | 'deviceTypes'
  | 'siteIds'
  | 'deviceIds'
  | 'eventTypes'
  | 'levels'

function setField(key: DraftKey, value: unknown): void {
  draft.value[key] = String(value ?? '')
}

function filterText(row: any): string {
  const filter = row.filter ?? {}
  const parts = [
    filter.deviceTypes?.length ? `deviceTypes=${filter.deviceTypes.join('|')}` : '',
    filter.siteIds?.length ? `siteIds=${filter.siteIds.join('|')}` : '',
    filter.deviceIds?.length ? `deviceIds=${filter.deviceIds.join('|')}` : '',
    filter.eventTypes?.length ? `eventTypes=${filter.eventTypes.join('|')}` : '',
    filter.levels?.length ? `levels=${filter.levels.join('|')}` : '',
  ].filter(Boolean)
  return parts.join(' · ') || '-'
}

async function load(): Promise<void> {
  loading.value = true
  try {
    items.value = (await runtimeApi.listSubscriptions()).items
  } catch (err) {
    ElMessage.error((err as Error).message)
  } finally {
    loading.value = false
  }
}

function openCreate(): void {
  Object.assign(draft.value, {
    targetType: 'mqtt',
    topic: '',
    url: '',
    secret: '',
    deviceTypes: '',
    siteIds: '',
    deviceIds: '',
    eventTypes: '',
    levels: '',
  })
  createDialog.value = true
}

async function createSubscription(): Promise<void> {
  if (draft.value.targetType === 'mqtt' && !draft.value.topic.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  if (draft.value.targetType === 'webhook' && !draft.value.url.trim()) {
    ElMessage.warning(t('common.required'))
    return
  }
  const filter: SubscriptionFilter = {
    deviceTypes: splitList(draft.value.deviceTypes),
    siteIds: splitList(draft.value.siteIds),
    deviceIds: splitList(draft.value.deviceIds),
    eventTypes: splitList(draft.value.eventTypes),
    levels: splitList(draft.value.levels) as AlertLevel[],
  }
  saving.value = true
  try {
    await runtimeApi.createSubscription({
      filter,
      target: {
        type: draft.value.targetType as 'mqtt' | 'webhook',
        topic: draft.value.targetType === 'mqtt' ? draft.value.topic.trim() : null,
        url: draft.value.targetType === 'webhook' ? draft.value.url.trim() : null,
        secret: draft.value.secret.trim() || null,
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

async function remove(row: any): Promise<void> {
  try {
    const reason = await requireReason(t('common.delete'), row.subscriptionId)
    await runtimeApi.deleteSubscription(row.subscriptionId)
    ElMessage.success(`${t('common.success')} (${reason})`)
    await load()
  } catch (err) {
    if (err instanceof Error && err.message) ElMessage.error(err.message)
  }
}

onMounted(() => void load())
</script>
