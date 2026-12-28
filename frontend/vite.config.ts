import { defineConfig, loadEnv } from 'vite'
import react from '@vitejs/plugin-react'

// The backend has no CORS middleware, so in development every `/api/*` call is
// proxied to it (default: a local uvicorn or `kubectl port-forward svc/backend 8000:8000`).
export default defineConfig(({ mode }) => {
  const env = loadEnv(mode, process.cwd(), '')
  const backend = env.BACKEND_URL || 'http://localhost:8000'

  return {
    plugins: [react()],
    server: {
      port: 5173,
      proxy: {
        '/api': {
          target: backend,
          changeOrigin: true,
          rewrite: (path) => path.replace(/^\/api/, ''),
        },
      },
    },
  }
})
