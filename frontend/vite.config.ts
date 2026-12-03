import { fileURLToPath } from 'node:url'
import { defineConfig } from 'vite'
import vue from '@vitejs/plugin-vue'

// 控制台只调用北向 API（§1.16 原则）；开发期通过代理转发到后端，
// 生产构建产物与 API 同源部署，避免跨域与绕过网关。
export default defineConfig({
  plugins: [vue()],
  resolve: {
    alias: [{ find: '@', replacement: fileURLToPath(new URL('./src', import.meta.url)) }],
  },
  server: {
    port: 5173,
    proxy: {
      '/v1': { target: 'http://127.0.0.1:8081', changeOrigin: true },
      '/healthz': { target: 'http://127.0.0.1:8081', changeOrigin: true },
      '/readyz': { target: 'http://127.0.0.1:8081', changeOrigin: true },
      '/metrics': { target: 'http://127.0.0.1:8081', changeOrigin: true },
    },
  },
  build: {
    outDir: 'dist',
    sourcemap: false,
  },
})
