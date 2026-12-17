<template>
  <div class="page">
    <div class="page-header">
      <div style="display: flex; align-items: center; gap: 12px">
        <el-button size="small" @click="goBack">{{ t('common.back') }}</el-button>
        <h2 class="page-title">{{ t('commandDetail.title') }}</h2>
        <el-tag v-if="command" :type="commandType(command.state)" size="small">{{ command.state }}</el-tag>
      </div>
      <el-button size="small" @click="load">{{ t('common.refresh') }}</el-button>
    </div>

    <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

    <el-card v-loading="loading" shadow="never" style="margin-bottom: 12px">
      <el-descriptions :column="2" border size="small">
        <el-descriptions-item :label="t('common.id')">
          <span class="mono">{{ command?.commandId ?? commandId }}</span>
        </el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.device')">
          <span class="mono">{{ command?.deviceId ?? '-' }}</span>
        </el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.service')">{{ command?.service ?? '-' }}</el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.state')">{{ command?.state ?? '-' }}</el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.attempt')">{{ command?.attempt ?? 0 }}</el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.idempotencyKey')">
          {{ command?.idempotencyKey || '-' }}
        </el-descriptions-item>
        <el-descriptions-item :label="t('commandDetail.expiresAt')">{{ formatTime(command?.expiresAt) }}</el-descriptions-item>
        <el-descriptions-item :label="t('common.updatedAt')">{{ formatTime(command?.updatedAt) }}</el-descriptions-item>
      </el-descriptions>
      <div class="muted" style="margin: 12px 0 8px">{{ t('commandDetail.params') }}</div>
      <pre class="json-block">{{ pretty(command?.params ?? {}) }}</pre>
      <template v-if="command?.error">
        <div class="muted" style="margin: 12px 0 8px">{{ t('commandDetail.error') }}</div>
        <pre class="json-block">{{ pretty(command.error) }}</pre>
      </template>
    </el-card>

    <el-tabs v-model="activeTab">
      <el-tab-pane :label="t('commandDetail.replies')" name="replies">
        <el-table v-loading="loading" :data="detail?.replies ?? []" stripe size="small" border>
          <el-table-column :label="t('commandDetail.receivedAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.receivedAt) }}</template>
          </el-table-column>
          <el-table-column prop="replyState" :label="t('commandDetail.replyState')" width="130" />
          <el-table-column prop="appliedState" :label="t('commandDetail.appliedState')" width="140" />
          <el-table-column :label="t('commandDetail.lateReply')" width="110">
            <template #default="{ row }">
              <el-tag :type="row.lateReply ? 'warning' : 'info'" size="small">
                {{ row.lateReply ? 'Y' : 'N' }}
              </el-tag>
            </template>
          </el-table-column>
          <el-table-column :label="t('commandDetail.deviceTs')" width="180">
            <template #default="{ row }">{{ formatTime(row.deviceTs) }}</template>
          </el-table-column>
          <el-table-column :label="t('commandDetail.replyKey')" min-width="220">
            <template #default="{ row }"><span class="mono">{{ row.replyKey }}</span></template>
          </el-table-column>
          <el-table-column :label="t('commandDetail.error')" min-width="200">
            <template #default="{ row }">
              <span class="mono">{{ row.error ? JSON.stringify(row.error) : '-' }}</span>
            </template>
          </el-table-column>
        </el-table>
        <el-empty v-if="!detail || detail.replies.length === 0" :description="t('commandDetail.noReplies')" />
      </el-tab-pane>

      <el-tab-pane :label="t('commandDetail.mergeTimeline')" name="merge">
        <el-table v-loading="loading" :data="mergeRows" stripe size="small" border>
          <el-table-column :label="t('common.createdAt')" width="180">
            <template #default="{ row }">{{ formatTime(row.time) }}</template>
          </el-table-column>
          <el-table-column prop="event" :label="t('commandDetail.mergeTimeline')" width="140" />
          <el-table-column prop="replyState" :label="t('commandDetail.replyState')" width="140" />
          <el-table-column prop="appliedState" :label="t('commandDetail.appliedState')" width="140" />
          <el-table-column :label="t('commandDetail.lateReply')" width="110">
            <template #default="{ row }">
              <el-tag v-if="row.late" type="warning" size="small">Y</el-tag>
              <span v-else class="muted">-</span>
            </template>
          </el-table-column>
          <el-table-column :label="t('commandDetail.error')" min-width="240">
            <template #default="{ row }">
              <span class="mono">{{ row.error ? JSON.stringify(row.error) : '-' }}</span>
            </template>
          </el-table-column>
        </el-table>
        <el-empty v-if="mergeRows.length === 0" :description="t('commandDetail.noAttempts')" />
      </el-tab-pane>
    </el-tabs>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { runtimeApi } from '@/api/runtime'
import type { Command, CommandReplyDetail } from '@/api/types'
import { formatTime, pretty } from '@/utils/format'

const { t } = useI18n()
const route = useRoute()
const router = useRouter()

const commandId = String(route.params.commandId ?? '')
const command = ref<Command | null>(null)
const detail = ref<CommandReplyDetail | null>(null)
const loading = ref(false)
const error = ref('')
const activeTab = ref('replies')

interface MergeRow {
  key: string
  time: string
  event: string
  replyState: string
  appliedState: string
  late: boolean
  error: Record<string, unknown> | null
}

const mergeRows = computed<MergeRow[]>(() => {
  if (!detail.value) return []
  const rows: MergeRow[] = []
  for (const attempt of detail.value.attempts) {
    rows.push({
      key: `attempt-${attempt.attempt}`,
      time: attempt.ts,
      event: `${t('commandDetail.dispatchAttempt')} #${attempt.attempt}`,
      replyState: attempt.replyState ?? '-',
      appliedState: '-',
      late: false,
      error: attempt.error,
    })
  }
  for (const reply of detail.value.replies) {
    rows.push({
      key: `reply-${reply.replyId}`,
      time: reply.receivedAt,
      event: t('commandDetail.replyMerge'),
      replyState: reply.replyState,
      appliedState: reply.appliedState,
      late: reply.lateReply,
      error: reply.error,
    })
  }
  rows.sort((left, right) => new Date(left.time).getTime() - new Date(right.time).getTime())
  return rows
})

function commandType(state: string): 'success' | 'warning' | 'danger' | 'info' | 'primary' {
  if (state === 'SUCCEEDED') return 'success'
  if (state === 'FAILED' || state === 'REJECTED' || state === 'TIMEOUT' || state === 'EXPIRED') return 'danger'
  if (state === 'RUNNING' || state === 'ACKED' || state === 'SENT') return 'primary'
  if (state === 'CANCELED') return 'info'
  return 'warning'
}

async function load(): Promise<void> {
  loading.value = true
  error.value = ''
  try {
    const [current, replies] = await Promise.all([
      runtimeApi.getCommand(commandId),
      runtimeApi.getCommandReplies(commandId),
    ])
    command.value = current
    detail.value = replies
  } catch (err) {
    error.value = (err as Error).message
    ElMessage.error(error.value)
  } finally {
    loading.value = false
  }
}

function goBack(): void {
  if (command.value?.deviceId) {
    void router.push(`/devices/${command.value.deviceId}`)
    return
  }
  router.back()
}

onMounted(() => void load())
</script>
