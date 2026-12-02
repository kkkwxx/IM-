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
