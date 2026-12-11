import { useCallback, useEffect, useId, useRef, useState, type FormEvent } from 'react'
import { UserRound, X } from 'lucide-react'
import { HttpError, type AuthSession, type Profile } from './auth.ts'
import { displayName, displayUID } from './profiles.ts'

export function Avatar({ uid, profile }: { uid: string; profile?: Profile }) {
  const [failed, setFailed] = useState('')
  const path = profile?.avatar_url ?? ''
  const src = /^\/avatars\/[a-f0-9]{32}$/u.test(path) ? '/api' + path : ''
  const tones = ['sage', 'sky', 'peach', 'lilac']
  const tone = tones[Array.from(uid).reduce((sum, char) => sum + char.codePointAt(0)!, 0) % tones.length]
  const name = displayName(uid, profile)
  const parts = name.split(/[\s_.-]+/u).filter(Boolean)
  const initials = parts.length > 1 ? parts.slice(0, 2).map(part => Array.from(part)[0]).join('') : Array.from(name)[0]
  useEffect(() => {
    if (!src || src !== failed) return
    const retry = () => setFailed('')
    window.addEventListener('online', retry, { once: true })
    return () => window.removeEventListener('online', retry)
  }, [failed, src])
  return <span className={'avatar ' + tone} aria-hidden>
    {src && src !== failed ? <img key={src} src={src} alt="" onError={() => setFailed(src)} /> : initials?.toUpperCase()}
  </span>
}

type SearchResult = { query: string; users: Profile[]; cursor: string; status: 'loading' | 'failed' | 'ready' }
type SearchRequest = { controller: AbortController; loading: boolean }

export function UserPicker({ auth, choose, unavailable, autoFocus, disabled, action }: {
  auth: AuthSession; choose: (user: Profile) => void; action: string
  unavailable?: (uid: string) => boolean; autoFocus?: boolean; disabled?: boolean
}) {
  const inputID = useId()
  const [query, setQuery] = useState('')
  const [result, setResult] = useState<SearchResult>()
  const active = useRef<SearchRequest | null>(null)
  const load = useCallback(async (query: string, cursor: string, request: SearchRequest) => {
    const { signal } = request.controller
    if (request.loading || signal.aborted) return
    request.loading = true
    setResult(current => cursor && current?.query === query
      ? { ...current, status: 'loading' }
      : { query, users: [], cursor: '', status: 'loading' })
    try {
      const page = await auth.searchUsers(query, cursor, signal)
      if (signal.aborted) return
      setResult(current => {
        const users = new Map(cursor && current?.query === query ? current.users.map(user => [user.uid, user]) : [])
        for (const user of page.users) users.set(user.uid, user)
        return { query, users: [...users.values()], cursor: page.next_cursor === cursor ? '' : page.next_cursor ?? '', status: 'ready' }
      })
    } catch {
      if (!signal.aborted) setResult(current => current?.query === query ? { ...current, status: 'failed' } : current)
    } finally {
      request.loading = false
    }
  }, [auth])

  useEffect(() => {
    if (!query) { setResult(undefined); return }
    const request = { controller: new AbortController(), loading: false }
    active.current = request
    const timer = window.setTimeout(() => void load(query, '', request), 250)
    return () => {
      clearTimeout(timer)
      request.controller.abort()
      active.current = null
    }
  }, [load, query])

  const page = result?.query === query ? result : undefined
  const users = page?.users.filter(user => !unavailable?.(user.uid)) ?? []
  const busy = !!query && (!page || page.status === 'loading')
  function more() {
    if (active.current && page) void load(query, page.cursor, active.current)
  }

  return <div className="user-picker">
    <label htmlFor={inputID}>搜索用户</label>
    <input id={inputID} autoFocus={autoFocus} disabled={disabled} value={query} placeholder="输入昵称或用户名"
      onKeyDown={event => {
        if (event.key === 'Enter' && !event.nativeEvent.isComposing) event.preventDefault()
      }}
      onChange={event => {
        if (event.target.value === query) return
        active.current?.controller.abort()
        setResult(undefined)
        setQuery(event.target.value)
      }} />
    {query && <div className="user-results" aria-busy={busy}>
      {users.length > 0 && <ul aria-label="搜索结果">{users.map(user => <li key={user.uid}>
        <button type="button" disabled={disabled} onClick={() => choose(user)}
          aria-label={action + ' ' + displayName(user.uid, user) + '（' + displayUID(user.uid) + '）'}>
          <Avatar uid={user.uid} profile={user} />
          <span><strong>{displayName(user.uid, user)}</strong><small>{displayUID(user.uid)}</small></span>
        </button>
      </li>)}</ul>}
      {busy && <p role="status">正在搜索…</p>}
      {page?.status === 'ready' && !users.length && <p role="status">没有可选择的用户</p>}
      {page?.status === 'failed' && <p className="error" role="alert">搜索失败，请重试。</p>}
      {page && (page.status === 'failed' || page.status === 'ready' && page.cursor) &&
        <button className="secondary user-more" type="button" disabled={disabled} onClick={more}>
          {page.status === 'failed' ? '重试搜索' : '加载更多'}
        </button>}
    </div>}
  </div>
}

const avatarLimit = 2 * 1024 * 1024
const imageTypes = ['image/png', 'image/jpeg']

export function ProfileDialog({ auth, uid, profile, close, save }: {
  auth: AuthSession; uid: string; profile?: Profile; close: () => void; save: (profile: Profile) => void
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const request = useRef<AbortController | null>(null)
  const [draft, setDraft] = useState<string>()
  const [busy, setBusy] = useState('')
  const [error, setError] = useState('')
  const [feedback, setFeedback] = useState('')
  const nickname = draft ?? profile?.nickname ?? ''
  useEffect(() => {
    dialog.current?.showModal()
    return () => request.current?.abort()
  }, [])

  function fail(message: string) {
    setFeedback('')
    setError(message)
  }

  async function update(label: string, perform: (signal: AbortSignal) => Promise<Profile>, done: string) {
    if (request.current) return
    const controller = new AbortController()
    request.current = controller
    setBusy(label)
    setFeedback('')
    setError('')
    try {
      const updated = await perform(controller.signal)
      if (controller.signal.aborted) return
      save(updated)
      setFeedback(done)
    } catch (err) {
      if (controller.signal.aborted) return
      if (err instanceof HttpError && err.message === 'invalid_nickname') fail('昵称最多 32 个字符，且不能包含控制字符。')
      else if (err instanceof HttpError && err.status === 413) fail('头像不能超过 2 MiB。')
      else if (err instanceof HttpError && (err.status === 400 || err.status === 415)) {
        fail('无法读取此图片，请选择有效的 PNG 或 JPEG。')
      } else fail('保存失败，请重试。')
    } finally {
      request.current = null
      if (!controller.signal.aborted) setBusy('')
    }
  }

  function submit(event: FormEvent) {
    event.preventDefault()
    const value = nickname.trim()
    if (Array.from(value).length > 32 || /\p{Cc}/u.test(value)) return fail('昵称最多 32 个字符，且不能包含控制字符。')
    void update('正在保存昵称…', async signal => {
      const updated = await auth.setNickname(value, signal)
      if (!signal.aborted) setDraft(undefined)
      return updated
    }, '昵称已保存。')
  }

  return <dialog className="new-chat profile-form" ref={dialog} aria-labelledby="profile-title"
    onCancel={event => { if (busy) event.preventDefault(); else close() }}>
    <form onSubmit={submit}>
      <header><span className="dialog-mark"><UserRound size={21} aria-hidden /></span>
        <button className="icon-button" type="button" disabled={!!busy} onClick={close} aria-label="关闭"><X size={19} /></button>
      </header>
      <h2 id="profile-title">编辑个人资料</h2>
      <div className="profile-preview"><Avatar uid={uid} profile={profile} />
        <span><strong>{displayName(uid, profile)}</strong><small>{displayUID(uid)}</small></span>
      </div>
      <label htmlFor="profile-avatar">头像（PNG 或 JPEG，最大 2 MiB）</label>
      <div className="profile-avatar-actions">
        <input id="profile-avatar" type="file" accept={imageTypes.join(',')} disabled={!!busy} onChange={event => {
          const file = event.target.files?.[0]
          event.target.value = ''
          if (!file) return
          if (file.size > avatarLimit) return fail('头像不能超过 2 MiB。')
          if (!file.size || !imageTypes.includes(file.type)) return fail('请选择有效的 PNG 或 JPEG 图片。')
          void update('正在上传头像…', signal => auth.uploadAvatar(file, signal), '头像已更新。')
        }} />
        {profile?.avatar_url && <button className="secondary" type="button" disabled={!!busy}
          onClick={() => void update('正在恢复默认头像…', signal => auth.removeAvatar(signal), '已恢复默认头像。')}>
          恢复默认
        </button>}
      </div>
      <label htmlFor="profile-nickname">昵称</label>
      <input autoFocus id="profile-nickname" value={nickname} disabled={!!busy}
        placeholder="留空时显示用户名" onChange={event => { setDraft(event.target.value); setError(''); setFeedback('') }} />
      {error && <p className="form-feedback error" role="alert">{error}</p>}
      {(busy || feedback) && <p className="profile-status" role="status">{busy || feedback}</p>}
      <footer><button className="secondary" type="button" disabled={!!busy} onClick={close}>关闭</button>
        <button className="primary" type="submit" disabled={!!busy || nickname.trim() === (profile?.nickname ?? '')}>保存昵称</button>
      </footer>
    </form>
  </dialog>
}
