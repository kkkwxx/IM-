import { byteLength, TEXT, USERNAME_BYTES, type Message } from './protocol.ts'
const STORAGE_KEY = import.meta.env?.IM_CACHE_SCOPE ? 'im.session.' + import.meta.env.IM_CACHE_SCOPE : 'im.session'
const REFRESH_MARGIN_MS = 30_000

type TokenPair = { access_token: string; refresh_token: string; expires_in: number }
type Tokens = { uid: string; access: string; refresh: string; expiresAt: number }
type SessionStorage = Pick<Storage, 'getItem' | 'setItem' | 'removeItem'>

export class HttpError extends Error {
  readonly status: number

  constructor(status: number, code?: string) {
    super(code || 'HTTP ' + status)
    this.status = status
  }
}

function readUID(access: string): string {
  const payload = access.split('.')[1]
  if (!payload) throw new Error('Invalid access token')
  const bytes = Uint8Array.from(atob(payload.replace(/-/g, '+').replace(/_/g, '/')), (char) => char.charCodeAt(0))
  const claims = JSON.parse(new TextDecoder().decode(bytes))
  if (typeof claims.uid !== 'string' || !claims.uid) throw new Error('Missing UID')
  return claims.uid
}

export type Group = { id: string; name: string; owner_uid: string; status: 0 | 1; created_at: string }
export type Conversation = {
  id: string; peer: string; group?: Group
  last?: import('./inbox.ts').Preview; read?: bigint; unread?: number; pinned?: boolean; muted?: boolean
}
export type InboxPatch = { pinned?: boolean; muted?: boolean; read_seq?: string }
export type Profile = { uid: string; nickname: string; avatar_url: string }
export type Contact = Profile & {
  state: 'none' | 'pending' | 'accepted' | 'rejected' | 'removed'; incoming: boolean; version: string
}
export type ContactView = 'friends' | 'incoming' | 'outgoing'
export type ContactAction = 'apply' | 'accept' | 'reject' | 'remove'
type ContactPage = { contacts: Contact[]; next_cursor?: string }
type ProfilePage = { users: Profile[]; next_cursor?: string }
type ConversationPage = {
  conversations: {
    conv_id: string; peer_uid?: string; group?: Group
    last_seq: string; timestamp_ms: number; sender: string; preview: string
    read_seq: string; unread: number; pinned: boolean; muted: boolean
  }[]
  next_cursor?: string
}

export class AuthSession {
  private tokens: Tokens | null = null
  private renewing: Promise<string> | null = null
  private readonly storage?: SessionStorage
  private readonly request: typeof fetch
  private readonly listeners = new Set<() => void>()

  constructor(storage?: SessionStorage, request: typeof fetch = (...args) => fetch(...args)) {
    this.request = request
    try {
      this.storage = storage ?? window.sessionStorage
      const value = JSON.parse(this.storage.getItem(STORAGE_KEY) ?? 'null') as Tokens | null
      if (value && typeof value.access === 'string' && typeof value.refresh === 'string'
        && Number.isFinite(value.expiresAt) && readUID(value.access) === value.uid) this.tokens = value
    } catch {
      // A blocked or invalid cache can be replaced by a fresh login.
    }
  }

  getUID = () => this.tokens?.uid ?? null

  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  private update(tokens: Tokens | null) {
    this.tokens = tokens
    try {
      if (tokens) this.storage?.setItem(STORAGE_KEY, JSON.stringify(tokens))
      else this.storage?.removeItem(STORAGE_KEY)
    } catch {
      // Login remains usable when browser storage is blocked.
    }
    for (const listener of this.listeners) listener()
  }

  logout() {
    this.renewing = null
    this.update(null)
  }

  private async post(path: string, body: Record<string, string>) {
    const response = await this.request('/api/' + path, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(10_000),
    })
    if (!response.ok) throw new HttpError(response.status)
    return response
  }

  async register(username: string, password: string) {
    await this.post('register', { username, password })
  }

  async login(username: string, password: string) {
    const response = await this.post('login', { username, password })
    const tokens = await this.readPair(response)
    this.renewing = null
    this.update(tokens)
  }

  private async readPair(response: Response): Promise<Tokens> {
    const pair = await response.json() as TokenPair
    if (!pair.access_token || !pair.refresh_token || !Number.isFinite(pair.expires_in) || pair.expires_in <= 0) {
      throw new Error('Invalid token response')
    }
    return {
      uid: readUID(pair.access_token),
      access: pair.access_token,
      refresh: pair.refresh_token,
      expiresAt: Date.now() + pair.expires_in * 1000,
    }
  }

  async accessToken(): Promise<string> {
    const tokens = this.tokens
    if (!tokens) throw new HttpError(401)
    if (tokens.expiresAt - REFRESH_MARGIN_MS > Date.now()) return tokens.access
    if (this.renewing) return this.renewing

    const pending = this.refresh(tokens)
    this.renewing = pending
    try {
      return await pending
    } finally {
      if (this.renewing === pending) this.renewing = null
    }
  }

  private async refresh(previous: Tokens) {
    try {
      const response = await this.post('refresh', { refresh_token: previous.refresh })
      const tokens = await this.readPair(response)
      if (this.tokens !== previous || tokens.uid !== previous.uid) throw new HttpError(401)
      this.update(tokens)
      return tokens.access
    } catch (error) {
      if (error instanceof HttpError && error.status === 401 && this.tokens === previous) this.logout()
      throw error
    }
  }

  async groupRequest<T = void>(path: string, signal: AbortSignal, method = 'GET', body?: object): Promise<T> {
    return this.authorized<T>('/groups' + path, signal, method, body)
  }

  patchInbox(id: string, patch: InboxPatch, signal: AbortSignal) {
    return this.authorized<void>('/inbox', signal, 'PATCH', { conv_id: id, ...patch })
  }

  profile(signal: AbortSignal) {
    return this.authorized<Profile>('/me', signal, 'GET')
  }

  setNickname(nickname: string, signal: AbortSignal) {
    return this.authorized<Profile>('/me', signal, 'PATCH', { nickname })
  }

  uploadAvatar(file: File, signal: AbortSignal) {
    return this.authorized<Profile>('/me/avatar', signal, 'PUT', file)
  }

  removeAvatar(signal: AbortSignal) {
    return this.authorized<Profile>('/me/avatar', signal, 'DELETE')
  }

  profiles(uids: string[], signal: AbortSignal) {
    return this.authorized<{ users: Profile[] }>('/users/profiles', signal, 'POST', { uids })
  }

  async searchUsers(query: string, after: string, signal: AbortSignal): Promise<ProfilePage> {
    if (/[^\p{White_Space}]/u.test(query)) {
      const params = new URLSearchParams({ q: query })
      if (after) params.set('after', after)
      return this.authorized<ProfilePage>('/users/search?' + params, signal, 'GET')
    }
    if (!query || after || byteLength(query) > USERNAME_BYTES) return { users: [] }
    // Whitespace-only UIDs can be looked up exactly without listing the directory.
    const { users } = await this.profiles([query], signal)
    return { users: users.filter(profile => profile.uid === query) }
  }

  contactPage(view: ContactView, after: string, signal: AbortSignal) {
    const params = new URLSearchParams({ view })
    if (after) params.set('after', after)
    return this.authorized<ContactPage>('/contacts?' + params, signal, 'GET')
  }

  pendingContacts(signal: AbortSignal) {
    return this.authorized<{ count: number }>('/contacts/pending', signal, 'GET')
  }

  contact(uid: string, signal: AbortSignal) {
    return this.authorized<Contact>('/contacts/relationship?' + new URLSearchParams({ uid }), signal, 'GET')
  }

  async changeContact({ uid, version }: Contact, action: ContactAction, signal: AbortSignal) {
    try {
      const contact = await this.authorized<Contact>('/contacts/relationship', signal, 'PUT', { uid, version, action })
      return { contact, reconciled: false }
    } catch (error) {
      // The server may have committed the write even if its response never reached this device.
      if (signal.aborted || error instanceof HttpError && error.status < 500 && error.status !== 409) throw error
      const contact = await this.contact(uid, signal)
      return { contact, reconciled: true }
    }
  }

  private async authorized<T>(path: string, signal: AbortSignal, method: string, body?: object): Promise<T> {
    const token = await this.accessToken()
    const binary = body instanceof Blob
    const response = await this.request('/api' + path, {
      method, headers: { Authorization: 'Bearer ' + token, 'Content-Type': binary ? body.type : 'application/json' },
      body: binary ? body : body && JSON.stringify(body),
      signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
    })
    if (!response.ok) {
      if (response.status === 401 && this.tokens?.access === token) this.logout()
      throw new HttpError(response.status, (await response.json().catch(() => null))?.error)
    }
    return response.status === 204 ? undefined as T : response.json()
  }

  async history(id: string, before: bigint, signal: AbortSignal) {
    const params = new URLSearchParams({ conv_id: id, limit: '50' })
    if (before) params.set('before_seq', String(before))
    type Item = Pick<Message, 'msgId' | 'from' | 'to' | 'timestampMs' | 'content' | 'direct'> & { seq: string }
    const page = await this.authorized<{ messages: Item[]; hasMore: boolean }>('/messages/history?' + params, signal, 'GET')
    return {
      hasMore: page.hasMore,
      messages: page.messages.map(m => ({
        ...m, seq: BigInt(m.seq), type: TEXT, requestMsgId: '', requestConvId: '', retryable: false,
      })),
    }
  }

  async conversations(signal: AbortSignal): Promise<Conversation[]> {
    const result: Conversation[] = []
    let after = ''
    do {
      const params = new URLSearchParams()
      if (after) params.set('after', after)
      const page = await this.authorized<ConversationPage>('/inbox?' + params, signal, 'GET')
      for (const row of page.conversations) {
        const seq = BigInt(row.last_seq)
        result.push({
          id: row.conv_id, peer: row.peer_uid ?? row.conv_id, group: row.group,
          pinned: row.pinned, muted: row.muted, unread: row.unread, read: BigInt(row.read_seq),
          last: seq ? { seq, from: row.sender, content: row.preview, timestampMs: row.timestamp_ms } : undefined,
        })
      }
      if (page.next_cursor && page.next_cursor === after) throw new Error('Invalid conversation cursor')
      after = page.next_cursor ?? ''
    } while (after)
    return result
  }
}
