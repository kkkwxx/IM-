import 'fake-indexeddb/auto'
import { test } from 'node:test'
import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { createCodec } from '../src/protocol.ts'
import { recordReceipt, type Pending } from '../src/history.ts'
import { openCache } from '../src/cache.ts'

const codec = createCodec(readFileSync(new URL('../../api/proto/im/v1/im.proto', import.meta.url), 'utf8'))
const entry: Pending = { peer: 'g:team', group: true, content: 'hello', msgId: '123', timestampMs: 1, state: 'sending' }
const frame = codec.decode(codec.send(entry.peer, entry.msgId, entry.content, false))
if (frame.kind !== 'message') throw Error()
const message = { ...frame.message, from: 'alice', seq: 9007199254740993n }

test('group frame and receipt cannot be confused with a g: username', () => {
  assert.equal(message.direct, false)
  assert.deepEqual(recordReceipt([entry], { ...message, direct: true }, 'alice'), [entry])
  assert.deepEqual(recordReceipt([entry], message, 'alice'), [])
})

test('durable outbox, scoped cache, atomic receipt and revocation', async () => {
  const cache = await openCache('alice')
  await cache.draft('g:team', 'hello')
  await cache.enqueue('g:team', entry)
  cache.close()
  const reopened = await openCache('alice')
  const bob = await openCache('bob')
  assert.deepEqual(await bob.read(), [])
  const [saved] = await reopened.read()
  assert.equal(saved.draft, '')
  assert.equal(saved.pending[0].msgId, entry.msgId)
  assert.equal(saved.pending[0].state, 'unconfirmed')
  await reopened.receive('g:team', [message], true, 0n)
  const [confirmed] = await reopened.read()
  assert.deepEqual(confirmed.pending, [])
  assert.equal(confirmed.history.cursor, message.seq)
  await reopened.forget('g:team')
  assert.deepEqual(await reopened.read(), [])
  reopened.close()
  bob.close()
})

test('sending from one tab preserves another tab’s newer draft', async () => {
  const first = await openCache('alice', 'tabs')
  const second = await openCache('alice', 'tabs')
  await first.draft(entry.peer, entry.content)
  await second.draft(entry.peer, 'next message')
  await first.enqueue(entry.peer, entry)
  const [saved] = await second.read()
  assert.equal(saved.draft, 'next message')
  assert.equal(saved.pending[0].msgId, entry.msgId)
  first.close()
  second.close()
})

test('a later page cannot certify a missing earlier page on disk', async () => {
  const cache = await openCache('alice', 'gap')
  await cache.receive('g:team', [{ ...message, seq: 101n }], true, 100n)
  assert.equal((await cache.read())[0].history.cursor, 0n)
  await cache.receive('g:team', [{ ...message, seq: 100n }], true, 0n)
  assert.equal((await cache.read())[0].history.cursor, 101n)
  cache.close()
})

test('old pages cannot advance sync and incomplete ranges miss the cache', async () => {
  const db = await openCache('alice', 'pages')
  const msgs = [1n, 3n, 5n, 9n].map(seq => ({ ...message, seq }))
  await db.savePage('g:team', 0n, { messages: msgs.slice(2), hasMore: true })
  assert.equal(await db.page('g:team', 5n), undefined)
  await db.savePage('g:team', 5n, { messages: msgs.slice(0, 2), hasMore: false })
  assert.deepEqual((await db.page('g:team', 5n))?.messages, msgs.slice(0, 2))
  const [meta] = await db.read()
  assert.equal(meta.history.cursor, 9n)
  assert.deepEqual(meta.history.messages, [])
  await db.draft('g:team', 'draft')
  await db.enqueue('g:team', entry)
  await db.trim(0)
  assert.equal(await db.page('g:team', 0n), undefined)
  assert.equal((await db.read())[0].draft, 'draft')
  assert.equal((await db.read())[0].pending.length, 1)
  db.close()
})

test('native v1 upgrade splits rows and retains old drafts and outbox', async () => {
  const name = JSON.stringify(['im', 'upgrade', 'alice'])
  await new Promise<void>((resolve, reject) => {
    const req = indexedDB.open(name, 1)
    req.onupgradeneeded = () => {
      const db = req.result
      db.createObjectStore('drafts', { keyPath: 'id' }).put({ id: entry.peer, draft: 'draft', peer: entry.peer })
      db.createObjectStore('rows', { keyPath: 'id' }).put({ id: entry.peer, pending: [entry],
        history: { cursor: message.seq, messages: [message] } })
    }
    req.onerror = () => reject(req.error)
    req.onsuccess = () => { req.result.close(); resolve() }
  })
  const cache = await openCache('alice', 'upgrade')
  const [row] = await cache.read()
  assert.equal(row.draft, 'draft')
  assert.equal(row.pending.length, 1)
  assert.equal((await cache.page(entry.peer, 0n))?.messages[0].seq, message.seq)
  cache.close()
})

test('tail follows confirmed live pushes without bridging missing sequences', async () => {
  const db = await openCache('alice', 'tail')
  const id = entry.peer
  await db.savePage(id, 0n, { messages: [], hasMore: false })
  await db.receive(id, [{ ...message, seq: 1n }], false, 0n)
  await db.receive(id, [{ ...message, seq: 3n }], false, 1n)
  assert.deepEqual((await db.page(id, 0n))?.messages.map(m => m.seq), [1n])
  await db.receive(id, [{ ...message, seq: 2n }], true, 1n)
  assert.deepEqual((await db.page(id, 0n))?.messages.map(m => m.seq), [1n, 2n, 3n])
  db.close()
})
