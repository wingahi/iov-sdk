import { createApp } from 'vue'
import { createPinia } from 'pinia'
import ElementPlus from 'element-plus'
import 'element-plus/dist/index.css'
import App from './App.vue'
import router from './router'
import { i18n } from './i18n'
import { configureApi } from './api/client'
import { useSessionStore } from './stores/session'
import { registerPermissionDirective } from './utils/perm'
import './styles/index.css'

const app = createApp(App)
const pinia = createPinia()

app.use(pinia)
app.use(i18n)
app.use(ElementPlus)

const session = useSessionStore(pinia)
configureApi({
  token: () => session.token,
  tenant: () => session.activeTenantId,
  onUnauthorized: () => {
    session.logout()
    if (router.currentRoute.value.name !== 'login') {
      void router.replace({ name: 'login', query: { redirect: router.currentRoute.value.fullPath } })
    }
  },
})

registerPermissionDirective(app)
app.use(router)
app.mount('#app')
