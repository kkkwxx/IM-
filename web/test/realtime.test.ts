import 'fake-indexeddb/auto'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import protobuf from 'protobufjs'
import { createCodec } from '../src/protocol.ts'
import { ChatSession } from '../src/chat.ts'
import type { AuthSession, Conversation } from '../src/auth.ts'

const schema = readFileSync(new URL('../../api/proto/im/v1/im.proto', import.meta.url), 'utf8')
const codec = createCodec(schema)
const frame = protobuf.parse(schema).root.lookupType('im.v1.Frame')
const decode = (bytes: Uint8Array) => frame.toObject(frame.decode(bytes), { defaults: true })

test('presence and typing use conversation IDs, never a supplied identity', () => {
  assert.deepEqual(decode(codec.watch(['g:1'])).presenceSub, { convIds: ['g:1'], userId: '' })
  assert.deepEqual(decode(codec.typing('g:1', true)).typingReq, { convId: 'g:1', active: true, userId: '' })
})

test('real-time signals are transient, scoped to selection and reconciled with the inbox', async t => {
  const sent: ReturnType<typeof decode>[] = []
  let ws: Socket
  class Socket {
    static OPEN = 1
    readyState = 1
    constructor() { ws = this }
    onopen!: () => void
    onmessage!: (e: { data: ArrayBuffer }) => void
    onclose!: () => void
    send(bytes: Uint8Array) { sent.push(decode(bytes)) }
    close() { this.onclose() }
    push(data: object) { this.onmessage({ data: Uint8Array.from(frame.encode(frame.fromObject(data)).finish()).buffer }) }
  }
  const timers = new Map<number, () => void>()
  const win = Object.assign(new EventTarget(), { location: { href: 'https://localhost/' }, setInterval,
    setTimeout(callback: () => void, delay: number) { timers.set(delay, callback); return delay } })
  Object.assign(globalThis, { window: win, WebSocket: Socket, document: Object.assign(new EventTarget(),
    { visibilityState: 'visible', hasFocus: () => true }) })
  const group: Conversation = { id: 'g:1', peer: 'g:1', group: { id: '1', owner_uid: 'bob', name: 'team', status: 0, created_at: '' } }
  const peer = { id: 'p:alice:bob', peer: 'bob', read: 0n, muted: true }
  let rows = [group, peer], calls = 0
  const auth = { accessToken: async () => 'token', getUID: () => 'alice',
    conversations: async () => { calls++; return rows }, history: async () => ({ messages: [], hasMore: false }) }
  const notices: string[] = []
  const chat = new ChatSession('alice', auth as unknown as AuthSession, codec, (_, msg) => notices.push(msg.content))
  t.after(() => chat.stop())
  await chat.start()
  ws!.onopen()
  chat.select(group)
  assert.deepEqual(sent.at(-1)?.presenceSub.convIds, [peer.id, group.id])
  const event = (type: number, fields = {}) => ws.push({ event: { type, convId: group.id, uid: 'bob', ...fields } })
  await new Promise(resolve => setImmediate(resolve))
  const contactsRevision = chat.snapshot().contactsRevision
  const initialInboxReads = calls
  ws!.push({ event: { type: 13 } })
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(chat.snapshot().contactsRevision, contactsRevision + 1)
  assert.equal(calls, initialInboxReads)
  const initial = calls
  event(10, { convId: peer.id })
  await new Promise(resolve => setImmediate(resolve))
  const immediate = calls
  assert.ok(immediate > initial)
  timers.get(1200)!()
  await new Promise(resolve => setImmediate(resolve))
  assert.ok(calls > immediate)
  event(20, { presence: { users: [{ uid: 'bob', online: true }] } })
  assert.ok(chat.snapshot().online.has('bob'))
  event(20, { presence: {} })
  assert.equal(chat.snapshot().online.size, 0)
  event(22, { active: true })
  event(22, { active: true, uid: 'alice' })
  assert.deepEqual(chat.snapshot().typing, ['bob'])
  timers.get(5000)!()
  assert.deepEqual(chat.snapshot().typing, [])
  event(22, { active: true })
  chat.draft(group, '1')
  chat.draft(group, '12')
  chat.select(chat.direct('bob'))
  assert.equal(chat.snapshot().selected?.muted, true)
  assert.equal(chat.snapshot().selected?.read, 0n)
  assert.deepEqual(sent.filter(f => f.typingReq).map(f => f.typingReq.active), [true, false])
  assert.deepEqual(chat.snapshot().typing, [])
  const push = { type: 1, direct: true, to: 'alice', from: 'bob', content: 'hello', seq: 1 }
  ws!.push({ message: push })
  chat.select(group)
  ws!.push({ message: { ...push, seq: 2 } })
  ws!.push({ message: { ...push, direct: false, to: group.id } })
  ws!.push({ message: { ...push, from: 'alice', to: 'bob', seq: 3 } })
  assert.deepEqual(notices, [])
  rows = [group, { ...peer, muted: false }]
  event(12, { convId: peer.id })
  await new Promise(resolve => setImmediate(resolve))
  assert.equal(chat.snapshot().conversations.find(c => c.id === peer.id)?.muted, false)
  const message = { ...push, seq: 4 }
  ws!.push({ message })
  ws!.push({ message })
  assert.deepEqual(notices, ['hello'])
  rows = [peer]
  event(4, { uid: 'alice' })
  assert.equal(chat.snapshot().selected, null)
  assert.ok(chat.snapshot().removed)
  // A dead Gateway must not leave presence/typing behind or accept stale frames.
  chat.select(peer)
  await new Promise<void>(resolve => {
    if (chat.snapshot().page.ready) return resolve()
    const unsubscribe = chat.subscribe(() => {
      if (chat.snapshot().page.ready) { unsubscribe(); resolve() }
    })
  })
  event(20, { presence: { users: [{ uid: 'bob', online: true }] } })
  event(22, { convId: peer.id, active: true })
  const previous = ws!
  const cursor = chat.snapshot().histories[peer.id].cursor
  ws!.close()
  assert.equal(chat.snapshot().connection, 'reconnecting')
  assert.equal(chat.snapshot().online.size, 0)
  assert.deepEqual(chat.snapshot().typing, [])
  const retry = Array.from(timers).at(-1)
  assert.ok(retry)
  assert.ok(retry[0] >= 1000 && retry[0] < 1250)
  const offset = sent.length
  const revisionBeforeReconnect = chat.snapshot().contactsRevision
  retry[1]()
  await new Promise(resolve => setImmediate(resolve))
  assert.notEqual(ws!, previous)
  ws!.onopen()
  assert.equal(chat.snapshot().contactsRevision, revisionBeforeReconnect + 1)
  const resumed = sent.slice(offset)
  assert.deepEqual(resumed.find(f => f.presenceSub)?.presenceSub.convIds, [peer.id])
  const sync = resumed.find(f => f.syncReq)?.syncReq
  assert.equal(sync.convId, peer.id)
  assert.equal(String(sync.since), String(cursor))
  previous.push({ event: { type: 22, convId: peer.id, uid: 'bob', active: true } })
  assert.deepEqual(chat.snapshot().typing, [])
  const recovered = { ...push, seq: String(cursor + 1n), content: 'offline' }
  ws!.push({ syncResp: { convId: peer.id, messages: [recovered] } })
  ws!.push({ message: recovered })
  assert.equal(chat.snapshot().histories[peer.id].messages.filter(m => m.content === 'offline').length, 1)
})
