import { useState, type FormEvent } from 'react'
import { Eye, EyeOff, LockKeyhole, MessageCircle, MessagesSquare, UserRound } from 'lucide-react'
import { type AuthSession, HttpError } from './auth.ts'
import { byteLength, USERNAME_BYTES } from './protocol.ts'

export function Brand() {
  return <span className="brand-mark"><MessagesSquare size={23} strokeWidth={2} aria-hidden /></span>
}

export function AuthScreen({ auth }: { auth: AuthSession }) {
  const [mode, setMode] = useState<'login' | 'register'>('login')
  const [username, setUsername] = useState('')
  const [password, setPassword] = useState('')
  const [showPassword, setShowPassword] = useState(false)
  const [busy, setBusy] = useState(false)
  const [error, setError] = useState('')
  const [notice, setNotice] = useState('')
  const isRegister = mode === 'register'

  function changeMode(next: typeof mode) {
    if (next === mode) return
    setMode(next)
    setPassword('')
    setShowPassword(false)
    setError('')
    setNotice('')
  }

  async function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (busy) return
    setError('')
    setNotice('')
    if (isRegister && byteLength(username) > USERNAME_BYTES) {
      setError('用户名最多 32 字节，中文和表情占用多个字节。')
      return
    }
    if (isRegister && (byteLength(password) < 6 || byteLength(password) > 72)) {
      setError('密码需要 6 至 72 字节。')
      return
    }
    setBusy(true)
    try {
      if (isRegister) {
        await auth.register(username, password)
        changeMode('login')
        setNotice('账号已创建，请用新账号登录。')
      } else {
        await auth.login(username, password)
      }
    } catch (problem) {
      if (problem instanceof HttpError && problem.status === 401) {
        setError('用户名或密码有误。')
      } else if (problem instanceof HttpError && problem.status === 409) {
        setError('这个用户名已被使用。')
      } else if (problem instanceof HttpError && problem.status === 400) {
        setError('请检查用户名和密码的长度。')
      } else {
        setError('暂时无法连接账户服务，请稍后重试。')
      }
    } finally {
      setBusy(false)
    }
  }

  return (
    <main className="auth-page">
      <section className="auth-hero" aria-label="IM 工作台">
        <div className="hero-brand"><Brand /><span>IM 工作台</span></div>
        <div className="hero-art" aria-hidden>
          <div className="orbit orbit-large" />
          <div className="orbit orbit-small" />
          <div className="orbit-dot dot-coral" />
          <div className="orbit-dot dot-mint" />
          <div className="art-bubble art-primary"><MessagesSquare size={94} strokeWidth={1.35} /></div>
          <div className="art-bubble art-reply"><MessageCircle size={33} strokeWidth={1.7} /></div>
        </div>
      </section>
      <section className="auth-content" aria-labelledby="auth-title">
        <div className="auth-form-wrap">
          <div className="mobile-brand"><Brand /> IM 工作台</div>
          <h1 id="auth-title">{isRegister ? '创建账号' : '登录 IM'}</h1>
          <p className="auth-description">{isRegister ? '创建账号后即可发起私聊或创建群聊。' : '登录后进入你的会话。'}</p>
          <div className="auth-switch" role="group" aria-label="账户操作">
            <button type="button" disabled={busy} aria-pressed={!isRegister} onClick={() => changeMode('login')}>登录</button>
            <button type="button" disabled={busy} aria-pressed={isRegister} onClick={() => changeMode('register')}>注册</button>
          </div>
          <form className="auth-form" onSubmit={submit}>
            <label htmlFor="username">用户名</label>
            <div className="field">
              <UserRound size={18} aria-hidden />
              <input id="username" required autoComplete="username" value={username}
                placeholder="输入用户名" onChange={(event) => setUsername(event.target.value)} />
            </div>
            <label htmlFor="password">密码</label>
            <div className="field">
              <LockKeyhole size={18} aria-hidden />
              <input id="password" required type={showPassword ? 'text' : 'password'} value={password}
                autoComplete={isRegister ? 'new-password' : 'current-password'}
                placeholder={isRegister ? '输入至少 6 字节的密码' : '输入密码'}
                onChange={(event) => setPassword(event.target.value)} />
              <button type="button" className="icon-button" aria-label={showPassword ? '隐藏密码' : '显示密码'}
                onClick={() => setShowPassword(!showPassword)}>
                {showPassword ? <EyeOff size={18} /> : <Eye size={18} />}
              </button>
            </div>
            {error && <p className="form-feedback error" role="alert">{error}</p>}
            {notice && <p className="form-feedback success" role="status">{notice}</p>}
            <button className="primary auth-submit" type="submit" disabled={busy}>
              {busy ? '处理中…' : isRegister ? '注册账号' : '登录'}
            </button>
          </form>
        </div>
      </section>
    </main>
  )
}
