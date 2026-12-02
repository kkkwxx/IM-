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
export type Conversation = { id: string; peer: string; group?: Group }
type ConversationPage = {
  conversations: { conv_id: string; peer_uid: string }[]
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
    const token = await this.accessToken()
    const response = await this.request('/api/groups' + path, {
      method, headers: { Authorization: 'Bearer ' + token, 'Content-Type': 'application/json' },
      body: body && JSON.stringify(body),
      signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
    })
    if (!response.ok) {
      if (response.status === 401 && this.tokens?.access === token) this.logout()
      throw new HttpError(response.status, (await response.json().catch(() => null))?.error)
    }
    return response.status === 204 ? undefined as T : response.json()
  }

  async conversations(signal: AbortSignal): Promise<Conversation[]> {
    const result: Conversation[] = []
    let after = ''
    do {
      const token = await this.accessToken()
      const params = new URLSearchParams({ limit: '100' })
      if (after) params.set('after', after)
      const response = await this.request('/api/conversations?' + params, {
        headers: { Authorization: 'Bearer ' + token },
        signal: AbortSignal.any([signal, AbortSignal.timeout(10_000)]),
      })
      if (!response.ok) {
        if (response.status === 401 && this.tokens?.access === token) this.logout()
        throw new HttpError(response.status)
      }
      const page = await response.json() as ConversationPage
      result.push(...page.conversations.map(({ conv_id, peer_uid }) => ({ id: conv_id, peer: peer_uid })))
      if (page.next_cursor && page.next_cursor === after) throw new Error('Invalid conversation cursor')
      after = page.next_cursor ?? ''
    } while (after)
    return result
  }
}
