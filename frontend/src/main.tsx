import { StrictMode, useEffect, useState } from 'react'
import { createRoot } from 'react-dom/client'

type ConnectionStatus = 'checking' | 'connected' | 'unavailable'

const statusText: Record<ConnectionStatus, string> = {
  checking: 'Backend bağlantısı kontrol ediliyor…',
  connected: 'Backend bağlantısı kuruldu.',
  unavailable: 'Backend’e bağlanılamadı.',
}

const backendUrl = import.meta.env.VITE_BACKEND_URL ?? 'http://127.0.0.1:8000'

async function isBackendHealthy(signal: AbortSignal): Promise<boolean> {
  try {
    const response = await fetch(new URL('/health', backendUrl), {
      cache: 'no-store',
      signal,
    })
    if (!response.ok) return false

    const body: { status?: string } | null = await response.json()
    return body?.status === 'ok'
  } catch {
    return false
  }
}

function App() {
  const [status, setStatus] = useState<ConnectionStatus>('checking')

  useEffect(() => {
    const controller = new AbortController()
    const signal = AbortSignal.any([controller.signal, AbortSignal.timeout(5000)])

    void isBackendHealthy(signal).then((connected) => {
      if (!controller.signal.aborted) {
        setStatus(connected ? 'connected' : 'unavailable')
      }
    })

    return () => controller.abort()
  }, [])

  return (
    <main>
      <p role="status">{statusText[status]}</p>
    </main>
  )
}

createRoot(document.getElementById('root')!).render(
  <StrictMode>
    <App />
  </StrictMode>,
)
