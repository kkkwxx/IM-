import './style.css'
import { useSyncExternalStore } from 'react'
import { createRoot } from 'react-dom/client'
import { AuthSession } from './auth.ts'
import { AuthScreen } from './AuthScreen.tsx'
import { Workspace } from './Workspace.tsx'

const auth = new AuthSession()

function App() {
  const uid = useSyncExternalStore(auth.subscribe, auth.getUID)
  return uid ? <Workspace key={uid} uid={uid} auth={auth} /> : <AuthScreen auth={auth} />
}

createRoot(document.getElementById('root')!).render(<App />)
