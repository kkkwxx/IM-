import { rank, readThrough } from './inbox.ts'
import { openCache } from './cache.ts'
import { HttpError, type AuthSession, type Conversation, type Group, type InboxPatch } from './auth.ts'
import { emptyHistory, mergeHistory, retain, recordReceipt, type History, type Pending } from './history.ts'
import {
  type createCodec, type Frame, type Message, type RealtimeEvent, CONTACTS_UPDATED, directConversationID, directPeer,
  newMessageID, SYSTEM, TEXT,
} from './protocol.ts'

type Connection = 'connecting' | 'connected' | 'reconnecting'
type Snapshot = {
  online: ReadonlySet<string>
  typing: string[]
  notice: string
  membersVersion: number
  contactsRevision: number
  connection: Connection
  conversations: Conversation[]
  histories: Record<string, History>
  errors: Record<string, string>
  pending: Pending[]
  syncing: ReadonlySet<string>
  loaded: boolean
  listError: boolean
  selected: Conversation | null
  drafts: Record<string, string>
  storageError: boolean
  saving: string | null
  settingError: string | null
  ready: boolean
  removed: boolean
  page: typeof initialPage
}

const initialPage = { loading: false, more: false, failed: false, first: 1_000_000, ready: false }
const SYNC_TIMEOUT = 8_000
const REFRESH_INTERVAL = 60_000
const SYNC_INTERVAL = 30_000
const groupChanges = ['', '创建了群聊', '邀请了新成员', '退出了群聊', '被移出群聊', '修改了群名', '解散了群聊']

export class ChatSession {
  private readonly uid: string
  private readonly auth: AuthSession
  private readonly codec: ReturnType<typeof createCodec>
  private readonly lifecycle = new AbortController()
  private readonly listeners = new Set<() => void>()
  private readonly syncRequests = new Map<string, number>()
  private readonly blockedSync = new Set<string>()
  private readonly sendTimers = new Map<string, number>()
  private socket: WebSocket | null = null
  private reconnectTimer: number | undefined
  private syncInterval: number | undefined
  private listInterval: number | undefined
  private cache?: Awaited<ReturnType<typeof openCache>>
  private pageRequest?: AbortController
  private cachedGroups = new Set<string>()
  private recent: string[] = []
  private inboxVersion = 0
  private loading = false
  private reload = false
  private seen = new Map<string, bigint>()
  private reading = new Set<string>()
  private previewTimer?: number
  private noticeTimer?: number
  private typingTimer?: number
  private lastTyped?: number
  private typists = new Map<string, number>()
  private watched = ''
  private readonly notify?: (c: Conversation, m: Message) => void
  private backoff = 1_000
  private state: Snapshot = {
    online: new Set(), typing: [], notice: '', membersVersion: 0, contactsRevision: 0,
    page: initialPage,
    drafts: {}, storageError: false, saving: null, settingError: null, ready: false, removed: false,
    connection: 'connecting', conversations: [], histories: {}, errors: {},
    pending: [], syncing: new Set(), loaded: false, listError: false, selected: null,
  }

  constructor(uid: string, auth: AuthSession, codec: ReturnType<typeof createCodec>, notify?: (c: Conversation, m: Message) => void) {
    this.notify = notify
    this.uid = uid
    this.auth = auth
    this.codec = codec
  }

  snapshot = () => this.state

  subscribe = (listener: () => void) => {
    this.listeners.add(listener)
    return () => { this.listeners.delete(listener) }
  }

  private update(patch: Partial<Snapshot>) {
    if (patch.selected !== undefined && (patch.selected?.id !== this.state.selected?.id ||
      (patch.selected?.group?.status === 1 && this.state.selected?.group?.status === 0))) {
      this.stopTyping()
      this.clearTypists()
      patch.typing = []
    }
    this.state = { ...this.state, ...patch }
    if (patch.conversations || patch.selected !== undefined || patch.connection === 'connected') this.watch()
    for (const listener of this.listeners) listener()
  }

  private storageFailed = () => this.update({ storageError: true })

  private watch() {
    if (this.socket?.readyState !== WebSocket.OPEN) return
    const { conversations, selected } = this.state
    const ids = conversations.filter(c => !c.group && c.read !== undefined)
      .sort((a, b) => Number(b.id === selected?.id) - Number(a.id === selected?.id) || rank(a, b))
      .slice(0, 100).map(c => c.id)
    if (selected?.group?.status === 0) ids.push(selected.id)
    const key = JSON.stringify([...ids].sort())
    if (key === this.watched) return
    this.watched = key
    this.socket.send(this.codec.watch(ids))
  }

  stopTyping = () => {
    clearTimeout(this.typingTimer)
    const id = this.state.selected?.id
    if (id && this.lastTyped !== undefined && this.socket?.readyState === WebSocket.OPEN) {
      this.socket.send(this.codec.typing(id, false))
    }
    this.lastTyped = undefined
  }

  private clearTypists() {
    for (const timer of this.typists.values()) clearTimeout(timer)
    this.typists.clear()
  }

  private setTyping(uid: string, active: boolean) {
    clearTimeout(this.typists.get(uid))
    if (active) this.typists.set(uid, window.setTimeout(() => this.setTyping(uid, false), 5000))
    else this.typists.delete(uid)
    this.update({ typing: [...this.typists.keys()] })
  }

  private recover = () => {
    if (document.visibilityState !== 'visible') return
    this.update({ membersVersion: this.state.membersVersion + 1, contactsRevision: this.state.contactsRevision + 1 })
    void this.refreshConversations()
    this.syncSelected()
  }

  refreshContacts = () => this.update({ contactsRevision: this.state.contactsRevision + 1 })

  async start() {
    try {
      this.cache = await openCache(this.uid, import.meta.env?.IM_CACHE_SCOPE)
      const saved = await this.cache.read()
      const drafts: Snapshot['drafts'] = {}
      const conversations: Conversation[] = []
      for (const row of saved) {
        if (row.id.startsWith('g:')) this.cachedGroups.add(row.id)
        drafts[row.id] = row.draft
        // Group rows are inaccessible until GET /groups confirms membership.
        if (row.id.startsWith('g:')) continue
        const first = row.history.messages[0]
        const peer = row.peer || row.pending[0]?.peer || (first && directPeer(first, this.uid))
        if (peer) conversations.push({ id: row.id, peer })
      }
      this.update({ drafts, conversations, pending: saved.flatMap(row => row.pending) })
    } catch {
      this.cache?.close()
      this.cache = undefined
      this.storageFailed()
    }
    if (this.lifecycle.signal.aborted) { this.cache?.close(); return }
    this.update({ ready: true })
    void this.refreshConversations()
    void this.connect()
    window.addEventListener('focus', this.recover, { signal: this.lifecycle.signal })
    document.addEventListener('visibilitychange', this.recover, { signal: this.lifecycle.signal })
    this.listInterval = window.setInterval(this.refreshConversations, REFRESH_INTERVAL)
    this.syncInterval = window.setInterval(() => this.syncSelected(), SYNC_INTERVAL)
  }

  stop() {
    this.stopTyping()
    this.clearTypists()
    clearTimeout(this.noticeTimer)
    this.lifecycle.abort()
    this.cache?.close()
    clearTimeout(this.previewTimer)
    clearTimeout(this.reconnectTimer)
    clearInterval(this.syncInterval)
    clearInterval(this.listInterval)
    const socket = this.socket
    this.socket = null
    socket?.close()
    this.clearTimers()
  }

  refreshConversations = async () => {
    if (!this.state.ready || this.lifecycle.signal.aborted) return
    if (this.loading) { this.reload = true; return }
    this.loading = true
    const version = this.inboxVersion
    try {
      const result = await this.auth.conversations(this.lifecycle.signal)
      if (this.lifecycle.signal.aborted) return
      if (version !== this.inboxVersion) { this.reload = true; return }
      const current = new Map(result.map(c => [c.id, c]))
      const known = new Set([...this.cachedGroups, ...Object.keys(this.state.histories), ...this.state.conversations.map(c => c.id)])
      for (const id of known) if (id.startsWith('g:') && !current.has(id)) this.removeGroup(id)
      // Local drafts and fresh direct pushes can precede discovery.
      for (const c of this.state.conversations) if (!c.group && !current.has(c.id)) current.set(c.id, c)
      const selected = this.state.selected
      this.update({ conversations: [...current.values()], loaded: true, listError: false,
        selected: selected && (current.get(selected.id) ?? selected) })
      for (const c of result) if (this.seen.has(c.id)) void this.flushRead(c)
      const active = this.state.selected
      if (active?.last && active.last.seq > (this.state.histories[active.id]?.cursor ?? 0n)) this.syncSelected()
    } catch {
      if (!this.lifecycle.signal.aborted) this.update({ loaded: true, listError: true })
    } finally {
      this.loading = false
      if (this.reload) { this.reload = false; void this.refreshConversations() }
    }
  }

  private async connect() {
    try {
      const token = await this.auth.accessToken()
      if (this.lifecycle.signal.aborted) return
      const url = new URL('/ws', window.location.href)
      url.protocol = url.protocol === 'https:' ? 'wss:' : 'ws:'
      url.searchParams.set('token', token)
      const socket = new WebSocket(url)
      this.socket = socket
      socket.binaryType = 'arraybuffer'

      const connectTimer = window.setTimeout(() => socket.close(), SYNC_TIMEOUT)
      socket.onopen = () => {
        clearTimeout(connectTimer)
        if (socket !== this.socket) return
        this.backoff = 1_000
        this.update({ connection: 'connected', membersVersion: this.state.membersVersion + 1,
          contactsRevision: this.state.contactsRevision + 1 })
        void this.refreshConversations()
        this.syncSelected()
      }
      socket.onmessage = ({ data }) => {
        if (socket !== this.socket || !(data instanceof ArrayBuffer)) return
        try {
          this.receive(this.codec.decode(new Uint8Array(data)))
        } catch {
          // Recover from a malformed frame without advancing the sync cursor.
          socket.close()
        }
      }
      socket.onclose = () => {
        clearTimeout(connectTimer)
        if (socket !== this.socket) return
        this.socket = null
        this.watched = ''
        this.stopTyping()
        this.clearTypists()
        this.clearTimers()
        this.update({
          online: new Set(), typing: [],
          syncing: new Set(),
          pending: this.state.pending.map((entry) => entry.state === 'sending'
            ? { ...entry, state: 'unconfirmed' }
            : entry),
        })
        this.reconnect()
      }
    } catch {
      this.reconnect()
    }
  }

  private reconnect() {
    if (this.lifecycle.signal.aborted || this.auth.getUID() !== this.uid) return
    this.update({ connection: 'reconnecting' })
    this.reconnectTimer = window.setTimeout(() => void this.connect(), this.backoff * (1 + Math.random() / 4))
    this.backoff = Math.min(this.backoff * 2, 15_000)
  }

  private clearTimers() {
    for (const timer of this.syncRequests.values()) clearTimeout(timer)
    for (const timer of this.sendTimers.values()) clearTimeout(timer)
    this.syncRequests.clear()
    this.sendTimers.clear()
  }

  direct(peer: string): Conversation {
    return { id: directConversationID(this.uid, peer), peer }
  }

  private groupChat(group: Group): Conversation {
    return { id: 'g:' + group.id, peer: 'g:' + group.id, group }
  }

  private replaceSummary(c: Conversation) {
    this.inboxVersion++
    this.update({
      conversations: this.state.conversations.map(item => item.id === c.id ? c : item),
      selected: this.state.selected?.id === c.id ? c : this.state.selected,
    })
  }

  async setting(id: string, patch: Pick<InboxPatch, 'muted' | 'pinned'>) {
    if (this.state.saving) return
    this.update({ saving: id, settingError: null })
    try {
      await this.auth.patchInbox(id, patch, this.lifecycle.signal)
      const current = this.state.conversations.find(c => c.id === id)
      if (current) this.replaceSummary({ ...current, ...patch })
    } catch {
      this.update({ settingError: id })
      void this.refreshConversations()
    } finally {
      this.update({ saving: null })
    }
  }

  read(id: string) {
    const c = this.state.selected
    const cursor = this.state.histories[id]?.cursor
    if (!this.state.page.ready || !c || c.id !== id || !cursor) return
    this.seen.set(id, cursor)
    void this.flushRead(c)
  }

  // Keep a visible push across conversation switches until settlement catches up.
  private async flushRead(c: Conversation) {
    const id = c.id
    const seen = this.seen.get(id) ?? 0n
    if (seen <= (c.read ?? 0n)) this.seen.delete(id)
    const seq = readThrough(c, seen)
    if (!seq || this.reading.has(id)) return
    this.reading.add(id)
    try {
      await this.auth.patchInbox(id, { read_seq: String(seq) }, this.lifecycle.signal)
      const current = this.state.conversations.find(item => item.id === id)
      if ((this.seen.get(id) ?? 0n) <= seq) this.seen.delete(id)
      if (current?.last?.seq === seq) this.replaceSummary({ ...current, read: seq, unread: 0 })
      else void this.refreshConversations()
    } catch {
      // The next successful inbox refresh retries if the conversation is still visible.
    } finally {
      this.reading.delete(id)
    }
  }

  applyGroup(group: Group, created = false) {
    this.inboxVersion++
    const chat = { ...this.state.conversations.find(c => c.group?.id === group.id), ...this.groupChat(group) }
    this.update({
      conversations: [...this.state.conversations.filter(c => c.id !== chat.id), chat],
      selected: this.state.selected?.id === chat.id ? chat : this.state.selected,
    })
    if (created) this.select(chat)
  }

  removeGroup(id: string) {
    this.inboxVersion++
    this.cachedGroups.delete(id)
    if (this.state.selected?.id === id) this.pageRequest?.abort()
    this.seen.delete(id)
    this.finishSync(id)
    this.blockedSync.delete(id)
    const histories = { ...this.state.histories }, drafts = { ...this.state.drafts }, errors = { ...this.state.errors }
    delete histories[id]
    delete drafts[id]
    delete errors[id]
    const pending = this.state.pending.filter(entry => {
      if (!entry.group || entry.peer !== id) return true
      clearTimeout(this.sendTimers.get(entry.msgId))
      this.sendTimers.delete(entry.msgId)
      return false
    })
    this.cache?.forget(id).catch(this.storageFailed)
    this.update({
      histories, drafts, errors, pending, conversations: this.state.conversations.filter(c => c.id !== id),
      ...(this.state.selected?.id === id ? { selected: null, removed: true } : {}),
    })
  }

  select(target: Conversation | null) {
    if (target) {
      const { id } = target
      this.blockedSync.delete(id)
      target = this.state.conversations.find(conversation => conversation.id === id) ?? target
      this.remember(target)
    }
    if (target && target.id === this.state.selected?.id) {
      if (this.state.page.failed) void this.loadPage()
      return
    }
    this.pageRequest?.abort()
    if (target) this.touch(target.id)
    this.update({ selected: target, removed: false, page: initialPage,
      histories: retain(this.state.histories, target?.id, this.recent) })
    if (target) void this.loadPage()
  }

  private touch(id: string) {
    this.recent = [id, ...this.recent.filter(key => key !== id)].slice(0, 10)
  }

  async loadPage() {
    const { selected, page } = this.state
    if (!selected || page.loading || (page.ready && !page.more)) return
    const id = selected.id
    const before = page.ready ? this.state.histories[id]?.messages[0]?.seq : 0n
    if (before === undefined) return
    const controller = new AbortController()
    this.pageRequest = controller
    const signal = AbortSignal.any([controller.signal, this.lifecycle.signal])
    const active = () => !signal.aborted && this.state.selected?.id === id && controller === this.pageRequest
    this.update({ page: { ...page, loading: true, failed: false } })
    try {
      const cached = await this.cache?.page(id, before).catch(this.storageFailed)
      if (!active()) return
      // The disk index can restore the conversation before the first inbox response.
      const latest = this.state.selected?.last?.seq
      const fresh = cached && (before || !latest || (cached.messages.at(-1)?.seq ?? 0n) >= latest)
      let result = cached || undefined
      if (!fresh) {
        try {
          result = await this.auth.history(id, before, signal)
          if (!active()) return
          this.cache?.savePage(id, before, result).catch(this.storageFailed)
        } catch (err) {
          if (!result || err instanceof HttpError) throw err
        }
      }
      if (!active() || !result) return
      const current = this.state.histories[id] ?? emptyHistory
      // A fresh tail replaces older windows. Preserve pushes received during the request.
      const base = before ? current : { cursor: 0n,
        messages: current.messages.filter(m => m.seq > (result.messages.at(-1)?.seq ?? 0n)) }
      const history = mergeHistory(base, result.messages, !before)
      const added = before ? history.messages.length - current.messages.length : 0
      const errors = { ...this.state.errors }
      delete errors[id]
      this.update({
        page: { ready: true, loading: false, more: result.hasMore, first: page.first - added, failed: false },
        histories: { ...this.state.histories, [id]: history }, errors,
        pending: result.messages.reduce((items, m) => recordReceipt(items, m, this.uid), this.state.pending),
      })
      if (!before) this.syncSelected()
    } catch (err) {
      if (!active()) return
      if (selected.group && err instanceof HttpError && err.status === 403) {
        this.removeGroup(id)
        return
      }
      this.update({ page: { ...page, failed: true, loading: false } })
    }
  }

  draft(target: Conversation, value: string) {
    if (!value.trim()) this.stopTyping()
    else if (target.id === this.state.selected?.id && this.socket?.readyState === WebSocket.OPEN &&
      (target.read !== undefined || target.group?.status === 0)) {
      const now = Date.now()
      if (this.lastTyped === undefined || now - this.lastTyped >= 3000) {
        this.socket.send(this.codec.typing(target.id, true))
        this.lastTyped = now
      }
      clearTimeout(this.typingTimer)
      this.typingTimer = window.setTimeout(this.stopTyping, 3000)
    }
    this.cache?.draft(target.id, value, target.peer).catch(this.storageFailed)
    this.update({ drafts: { ...this.state.drafts, [target.id]: value } })
  }

  private remember(target: Conversation) {
    if (this.state.conversations.some(entry => entry.id === target.id)) return
    this.update({ conversations: [...this.state.conversations, target] })
  }

  private syncSelected() {
    if (this.state.selected) this.sync(this.state.selected.id)
  }

  private sync(id: string) {
    if (this.state.selected?.id !== id || !this.state.page.ready) return
    if (this.socket?.readyState !== WebSocket.OPEN || this.syncRequests.has(id) || this.blockedSync.has(id)) return
    const socket = this.socket
    const cursor = this.state.histories[id]?.cursor ?? 0n
    socket.send(this.codec.sync(id, cursor))
    // SyncResponse has a conversation ID but no per-request ID.
    const timer = window.setTimeout(() => socket.close(), SYNC_TIMEOUT)
    this.syncRequests.set(id, timer)
    this.update({ syncing: new Set(this.syncRequests.keys()) })
  }

  private finishSync(id: string) {
    clearTimeout(this.syncRequests.get(id))
    this.syncRequests.delete(id)
    this.update({ syncing: new Set(this.syncRequests.keys()) })
  }

  private addMessages(id: string, messages: Message[], synced: boolean) {
    const before = this.state.histories[id] ?? emptyHistory
    if (!messages.length && !this.state.errors[id]) return before
    this.touch(id)
    const history = mergeHistory(before, messages, synced)
    if (messages.length) this.cache?.receive(id, messages, synced, before.cursor).catch(this.storageFailed)
    let pending = this.state.pending
    for (const message of messages) {
      const next = recordReceipt(pending, message, this.uid)
      if (next.length !== pending.length) {
        clearTimeout(this.sendTimers.get(message.msgId))
        this.sendTimers.delete(message.msgId)
      }
      pending = next
    }
    const errors = { ...this.state.errors }
    if (synced) delete errors[id]
    this.update({ histories: retain({ ...this.state.histories, [id]: history }, this.state.selected?.id, this.recent), pending, errors })
    return history
  }

  private hideGroup(id: string) {
    this.inboxVersion++
    this.finishSync(id)
    // Hide immediately. Only erase local records once the authoritative list confirms removal.
    this.cachedGroups.add(id)
    if (this.state.selected?.id === id) this.pageRequest?.abort()
    this.update({
      conversations: this.state.conversations.filter(c => c.id !== id),
      ...(this.state.selected?.id === id ? { selected: null, removed: true } : {}),
    })
  }

  private event({ type, convId, uid, active, presence }: RealtimeEvent) {
    if (type === CONTACTS_UPDATED) { this.refreshContacts(); return }
    if (type === 20 && presence) {
      this.update({ online: new Set(presence.users.filter(user => user.online).map(user => user.uid)) })
      return
    }
    const selected = this.state.selected
    if (type === 22) {
      if (selected?.id === convId && selected.group?.status !== 1 && uid && uid !== this.uid) this.setTyping(uid, active)
      return
    }
    if (groupChanges[type] && convId.startsWith('g:')) {
      const name = this.state.conversations.find(c => c.id === convId)?.group?.name
      if ((type === 3 || type === 4) && uid === this.uid) this.hideGroup(convId)
      clearTimeout(this.noticeTimer)
      this.update({ notice: (name ? '「' + name + '」' : '') + (uid === this.uid ? '你' : uid) + groupChanges[type],
        membersVersion: this.state.membersVersion + Number(selected?.id === convId) })
      this.noticeTimer = window.setTimeout(() => this.update({ notice: '' }), 5000)
    } else if (type < 10 || type > 12) return
    void this.refreshConversations()
    if (type === 10) {
      if (selected?.id === convId) this.syncSelected()
      this.afterSettlement()
    }
  }

  // Pushes and inbox invalidations can both precede the settled watermark.
  private afterSettlement() {
    if (this.previewTimer !== undefined) return
    this.previewTimer = window.setTimeout(() => {
      this.previewTimer = undefined
      void this.refreshConversations()
      const id = this.state.selected?.id
      const history = id && this.state.histories[id]
      if (history && (history.messages.at(-1)?.seq ?? 0n) > history.cursor) this.syncSelected()
    }, 1200)
  }

  private receive(frame: Frame) {
    if (frame.kind === 'event') return this.event(frame.event)
    if (frame.kind === 'sync') {
      const { convId, messages, hasMore } = frame
      if (!this.syncRequests.has(convId)) return
      this.finishSync(convId)
      this.addMessages(convId, messages, true)
      if (hasMore && messages.length > 0) this.sync(convId)
      return
    }
    if (frame.kind !== 'message') return
    const { message } = frame
    if (message.type === SYSTEM) {
      if (message.requestMsgId) this.markSend(message.requestMsgId, message.retryable ? 'unconfirmed' : 'rejected')
      if (message.requestConvId && this.syncRequests.has(message.requestConvId)) {
        if (!message.retryable && message.requestConvId.startsWith('g:')) {
          this.hideGroup(message.requestConvId)
          void this.refreshConversations()
          return
        }
        if (!message.retryable) this.blockedSync.add(message.requestConvId)
        this.finishSync(message.requestConvId)
        this.update({ errors: { ...this.state.errors, [message.requestConvId]: message.content } })
      }
      return
    }
    if (message.type !== TEXT || message.seq === 0n) return
    const peer = directPeer(message, this.uid)
    this.afterSettlement()
    const direct = peer ? this.direct(peer) : null
    const target = direct ? this.state.conversations.find(c => c.id === direct.id) ?? direct
      : this.state.conversations.find(c => c.group && c.id === message.to && !message.direct)
    if (!target) return
    this.remember(target)
    const previous = this.state.histories[target.id]
    const selected = this.state.selected?.id === target.id
    if (selected && this.typists.has(message.from)) this.setTyping(message.from, false)
    if (this.notify && this.state.loaded && !this.state.listError && !target.muted && message.from !== this.uid &&
      !(selected && document.visibilityState === 'visible' && document.hasFocus()) &&
      message.seq > (previous?.cursor ?? 0n) && !previous?.messages.some(m => m.seq === message.seq)) {
      try { this.notify(target, message) } catch { /* Browser notification failures cannot interrupt delivery. */ }
    }
    const history = this.addMessages(target.id, [message], false)
    if (message.seq > history.cursor && this.state.selected?.id === target.id) this.sync(target.id)
  }

  entryID(entry: Pending) {
    return entry.group ? entry.peer : directConversationID(this.uid, entry.peer)
  }

  private writable(id: string) {
    return !id.startsWith('g:') || this.state.conversations.some(c => c.id === id && c.group?.status === 0)
  }

  async send(target: Conversation, content: string) {
    this.stopTyping()
    if (!this.state.page.ready || !this.cache || this.socket?.readyState !== WebSocket.OPEN || !this.writable(target.id)) return
    const entry: Pending = { peer: target.peer, group: !!target.group, content,
      msgId: newMessageID(), timestampMs: Date.now(), state: 'unconfirmed' }
    const draft = this.state.drafts[target.id]
    try {
      await this.cache.enqueue(target.id, entry, draft)
    } catch {
      this.storageFailed()
      return
    }
    if (this.lifecycle.signal.aborted || !this.state.conversations.some(c => c.id === target.id)) return
    this.update({ pending: [...this.state.pending, entry],
      ...(draft === this.state.drafts[target.id] ? { drafts: { ...this.state.drafts, [target.id]: '' } } : {}),
    })
    this.retry(entry.msgId)
  }

  retry(msgId: string) {
    const entry = this.state.pending.find(item => item.msgId === msgId)
    if (entry?.state === 'unconfirmed' && this.writable(this.entryID(entry))) this.sendEntry({ ...entry, state: 'sending' })
  }

  async discard(entry: Pending) {
    try {
      await this.cache?.discard(this.entryID(entry), entry.msgId)
      this.update({ pending: this.state.pending.filter(item => item.msgId !== entry.msgId) })
    } catch { this.storageFailed() }
  }

  private sendEntry(entry: Pending) {
    if (this.socket?.readyState !== WebSocket.OPEN) return false
    const pending = [...this.state.pending.filter((item) => item.msgId !== entry.msgId), entry]
    this.update({ pending })
    try {
      this.socket.send(this.codec.send(entry.peer, entry.msgId, entry.content, !entry.group))
      this.sendTimers.set(entry.msgId, window.setTimeout(() => {
        this.markSend(entry.msgId, 'unconfirmed')
        this.sync(this.entryID(entry))
      }, SYNC_TIMEOUT))
      return true
    } catch {
      this.markSend(entry.msgId, 'unconfirmed')
      return true
    }
  }

  private markSend(msgId: string, state: Pending['state']) {
    const entry = this.state.pending.find(item => item.msgId === msgId)
    if (entry && state === 'rejected') {
      this.cache?.reject(this.entryID(entry), msgId).catch(this.storageFailed)
      if (entry.group) void this.refreshConversations()
    }
    clearTimeout(this.sendTimers.get(msgId))
    this.sendTimers.delete(msgId)
    this.update({ pending: this.state.pending.map((entry) => entry.msgId === msgId ? { ...entry, state } : entry) })
  }
}
