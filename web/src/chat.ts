import { openCache } from './cache.ts'
import { type AuthSession, type Conversation, type Group } from './auth.ts'
import { emptyHistory, mergeHistory, recordReceipt, type History, type Pending } from './history.ts'
import {
  type createCodec, type Frame, type Message, directConversationID, directPeer, newMessageID, SYSTEM, TEXT,
} from './protocol.ts'

type Connection = 'connecting' | 'connected' | 'reconnecting'
type Snapshot = {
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
  groupError: boolean
  ready: boolean
  removed: boolean
}

const SYNC_TIMEOUT = 8_000
const REFRESH_INTERVAL = 10_000
const SYNC_INTERVAL = 5_000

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
  private groupVersion = 0
  private loading = false
  private backoff = 1_000
  private state: Snapshot = {
    drafts: {}, storageError: false, groupError: false, ready: false, removed: false,
    connection: 'connecting', conversations: [], histories: {}, errors: {},
    pending: [], syncing: new Set(), loaded: false, listError: false, selected: null,
  }

  constructor(uid: string, auth: AuthSession, codec: ReturnType<typeof createCodec>) {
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
    this.state = { ...this.state, ...patch }
    for (const listener of this.listeners) listener()
  }

  private storageFailed = () => this.update({ storageError: true })

  async start() {
    try {
      this.cache = await openCache(this.uid, import.meta.env?.IM_CACHE_SCOPE)
      const saved = await this.cache.read()
      const histories: Snapshot['histories'] = {}
      const drafts: Snapshot['drafts'] = {}
      const conversations: Conversation[] = []
      for (const row of saved) {
        histories[row.id] = row.history
        drafts[row.id] = row.draft
        // Group rows are inaccessible until GET /groups confirms membership.
        if (row.id.startsWith('g:')) continue
        const first = row.history.messages[0]
        const peer = row.peer || row.pending[0]?.peer || (first && directPeer(first, this.uid))
        if (peer) conversations.push({ id: row.id, peer })
      }
      this.update({ histories, drafts, conversations, pending: saved.flatMap(row => row.pending) })
    } catch {
      this.cache?.close()
      this.cache = undefined
      this.storageFailed()
    }
    if (this.lifecycle.signal.aborted) { this.cache?.close(); return }
    this.update({ ready: true })
    void this.refreshConversations()
    void this.connect()
    this.listInterval = window.setInterval(this.refreshConversations, REFRESH_INTERVAL)
    this.syncInterval = window.setInterval(() => this.syncSelected(), SYNC_INTERVAL)
  }

  stop() {
    this.lifecycle.abort()
    this.cache?.close()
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
    void this.refreshGroups()
    if (this.loading) return
    this.loading = true
    try {
      const result = await this.auth.conversations(this.lifecycle.signal)
      if (this.lifecycle.signal.aborted) return
      // A real-time message may introduce a conversation before the settled index exposes it.
      const byID = new Map(this.state.conversations.map((conversation) => [conversation.id, conversation]))
      for (const conversation of result) byID.set(conversation.id, conversation)
      this.update({ conversations: Array.from(byID.values()), loaded: true, listError: false })
    } catch {
      if (!this.lifecycle.signal.aborted) this.update({ loaded: true, listError: true })
    } finally {
      this.loading = false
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
        this.update({ connection: 'connected' })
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
        this.clearTimers()
        this.update({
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

  async refreshGroups() {
    const version = ++this.groupVersion
    try {
      const { groups } = await this.auth.groupRequest<{ groups: Group[] }>('', this.lifecycle.signal)
      if (this.lifecycle.signal.aborted || version !== this.groupVersion) return
      const current = new Map(groups.map(group => ['g:' + group.id, this.groupChat(group)]))
      const known = new Set([...Object.keys(this.state.histories), ...this.state.conversations.map(c => c.id)])
      for (const id of known) if (id.startsWith('g:') && !current.has(id)) this.removeGroup(id)
      const selected = this.state.selected
      this.update({
        conversations: [...this.state.conversations.filter(c => !c.group), ...current.values()],
        selected: selected?.group ? current.get(selected.id) ?? null : selected,
        groupError: false,
      })
    } catch {
      if (version === this.groupVersion) this.update({ groupError: true })
    }
  }

  applyGroup(group: Group, created = false) {
    this.groupVersion++
    const chat = this.groupChat(group)
    this.update({
      conversations: [...this.state.conversations.filter(c => c.id !== chat.id), chat],
      selected: this.state.selected?.id === chat.id ? chat : this.state.selected,
    })
    if (created) this.select(chat)
  }

  removeGroup(id: string) {
    this.groupVersion++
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
      this.blockedSync.delete(target.id)
      this.remember(target)
    }
    this.update({ selected: target, removed: false })
    this.syncSelected()
  }

  draft(target: Conversation, value: string) {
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
    this.update({ histories: { ...this.state.histories, [id]: history }, pending, errors })
    return history
  }

  private receive(frame: Frame) {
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
          const id = message.requestConvId
          this.finishSync(id)
          // Hide immediately. Only erase local records once the authoritative list confirms removal.
          this.update({
            conversations: this.state.conversations.filter(c => c.id !== id),
            histories: { ...this.state.histories, [id]: this.state.histories[id] ?? emptyHistory },
            ...(this.state.selected?.id === id ? { selected: null, removed: true } : {}),
          })
          void this.refreshGroups()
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
    const target = peer ? this.direct(peer) : this.state.conversations.find(c => c.group && c.id === message.to && !message.direct)
    if (!target) return
    this.remember(target)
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
    if (!this.cache || this.socket?.readyState !== WebSocket.OPEN || !this.writable(target.id)) return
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
      if (entry.group) void this.refreshGroups()
    }
    clearTimeout(this.sendTimers.get(msgId))
    this.sendTimers.delete(msgId)
    this.update({ pending: this.state.pending.map((entry) => entry.msgId === msgId ? { ...entry, state } : entry) })
  }
}
