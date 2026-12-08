import { defineConfig } from 'vite'
import react from '@vitejs/plugin-react'

const apiTarget = process.env.VITE_API_TARGET ?? 'http://localhost:8000'
const websocketTarget = apiTarget.replace(/^http/, 'ws')

export default defineConfig({
  plugins: [react()],
  server: {
    host: '127.0.0.1',
    port: 5174,
    strictPort: true,
    proxy: {
      '/api': apiTarget,
      '/graphql': apiTarget,
      '/ws': { target: websocketTarget, ws: true },
    },
  },
  preview: { host: '127.0.0.1', port: 5174, strictPort: true },
  test: { environment: 'jsdom', setupFiles: './src/test/setup.ts', exclude: ['e2e/**', '**/node_modules/**', '**/dist/**'] },
})
