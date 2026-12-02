import { fileURLToPath } from 'node:url'
import { createHash } from 'node:crypto'
import react from '@vitejs/plugin-react'
import { defineConfig } from 'vite'

export default defineConfig({
  define: {
    'import.meta.env.IM_CACHE_SCOPE': JSON.stringify(createHash('sha256').update(JSON.stringify([
      process.env.IM_LOGIC_HTTP, process.env.IM_GATEWAY_WS, process.env.IM_CACHE_SCOPE,
    ])).digest('hex')),
  },
  plugins: [react()],
  server: {
    fs: {
      allow: [
        fileURLToPath(new URL('.', import.meta.url)),
        fileURLToPath(new URL('../api/proto', import.meta.url)),
      ],
    },
    proxy: {
      '/api/': {
        target: process.env.IM_LOGIC_HTTP || 'http://127.0.0.1:8082',
        rewrite: (path) => path.replace(/^\/api/, ''),
      },
      '/ws': {
        target: process.env.IM_GATEWAY_WS || 'ws://127.0.0.1:8081',
        ws: true,
      },
    },
  },
})
