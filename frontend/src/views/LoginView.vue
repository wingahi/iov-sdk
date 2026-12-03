<template>
  <div class="login-page">
    <div class="login-card">
      <div style="display: flex; justify-content: space-between; align-items: center">
        <h1 class="login-title">{{ t('login.title') }}</h1>
        <el-select :model-value="locale" size="small" style="width: 110px" @change="changeLocale">
          <el-option label="中文" value="zh-CN" />
          <el-option label="English" value="en-US" />
        </el-select>
      </div>
      <p class="login-subtitle">{{ t('login.subtitle') }}</p>

      <el-alert v-if="error" :title="error" type="error" show-icon :closable="false" style="margin-bottom: 12px" />

      <el-form label-position="top" @submit.prevent="submit">
        <el-form-item :label="t('login.token')">
          <el-input
            v-model="token"
            type="textarea"
            :rows="5"
            :placeholder="t('login.tokenPlaceholder')"
            class="mono"
          />
        </el-form-item>
        <el-form-item :label="t('login.tenantOptional')">
          <el-input v-model="tenant" placeholder="uuid" />
        </el-form-item>
        <el-button type="primary" style="width: 100%" :loading="loading" @click="submit">
          {{ t('login.submit') }}
        </el-button>
      </el-form>
    </div>
  </div>
</template>

<script setup lang="ts">
import { computed, onMounted, ref } from 'vue'
import { useRoute, useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'
import { ElMessage } from 'element-plus'
import { useSessionStore } from '@/stores/session'
import { setLocale, type Locale } from '@/i18n'

const { t, locale } = useI18n()
const route = useRoute()
const router = useRouter()
const session = useSessionStore()

const token = ref('')
const tenant = ref('')
const loading = ref(false)
const error = ref('')
const redirect = computed(() => (route.query.redirect as string) || '/ops')

onMounted(() => {
  if (session.isAuthenticated) {
    void router.replace(redirect.value)
  }
})

async function submit(): Promise<void> {
  error.value = ''
  if (!token.value.trim()) {
    error.value = t('login.required')
    return
  }
  loading.value = true
  try {
    await session.login(token.value, tenant.value)
    ElMessage.success(t('login.verified'))
    await router.replace(redirect.value)
  } catch (err) {
    error.value = (err as Error).message || t('login.invalid')
  } finally {
    loading.value = false
  }
}

function changeLocale(value: string): void {
  setLocale(value as Locale)
}
</script>
