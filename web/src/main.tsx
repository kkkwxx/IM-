import './style.css'
import { lazy, Suspense, useSyncExternalStore } from 'react'
import { createRoot } from 'react-dom/client'
import { AuthSession } from './auth.ts'
import { AuthScreen } from './AuthScreen.tsx'
const Workspace = lazy(() => import('./Workspace.tsx').then(m => ({ default: m.Workspace })))

const auth = new AuthSession()

function App() {
  const uid = useSyncExternalStore(auth.subscribe, auth.getUID)
  return uid ? <Suspense fallback={<p role="status">正在打开会话…</p>}><Workspace key={uid} uid={uid} auth={auth} /></Suspense> : <AuthScreen auth={auth} />
}

createRoot(document.getElementById('root')!).render(<App />)
