<template>
  <div class="login-page">
    <el-result icon="warning" :title="t('forbidden.title')" :sub-title="t('forbidden.desc')">
      <template #extra>
        <el-button type="primary" @click="router.replace('/ops')">{{ t('forbidden.back') }}</el-button>
      </template>
    </el-result>
  </div>
</template>

<script setup lang="ts">
import { useRouter } from 'vue-router'
import { useI18n } from 'vue-i18n'

const { t } = useI18n()
const router = useRouter()
</script>
