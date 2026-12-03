import type { App } from 'vue'
import { useSessionStore } from '@/stores/session'

/** 按钮级 RBAC：v-perm="'device:write'" 或 v-perm="['a','b']"（任一满足）。 */
export function registerPermissionDirective(app: App): void {
  app.directive('perm', {
    mounted(el: HTMLElement, binding) {
      const store = useSessionStore()
      const value = binding.value as string | string[] | undefined
      if (!value) return
      const permitted = Array.isArray(value) ? value.some((item) => store.has(item)) : store.has(value)
      if (!permitted) {
        el.remove()
      }
    },
  })
}
