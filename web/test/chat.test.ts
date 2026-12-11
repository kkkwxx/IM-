import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mergeHistory, recordReceipt, retain } from '../src/history.ts'
import type { Message } from '../src/protocol.ts'

function message(seq: bigint, msgId = `id-${seq}`): Message {
  return { seq, msgId, from: 'alice', to: 'bob', type: 1, direct: true, content: '你好', timestampMs: 0,
    requestMsgId: '', requestConvId: '', retryable: false }
}

test('keeps the sync cursor behind a gap even when higher messages are displayed', () => {
  const push = mergeHistory({ messages: [], cursor: 0n }, [message(4n)], false)
  assert.equal(push.cursor, 0n)
  assert.deepEqual(push.messages.map(({ seq }) => seq), [4n])
  const synced = mergeHistory(push, [message(1n), message(3n), message(4n)], true)
  assert.equal(synced.cursor, 4n)
  assert.deepEqual(synced.messages.map(({ seq }) => seq), [1n, 3n, 4n])
})

test('advances the cursor when an out-of-order real-time gap fills', () => {
  const afterGap = mergeHistory({ messages: [], cursor: 1n }, [message(3n)], false)
  const history = mergeHistory(afterGap, [message(2n)], false)
  assert.equal(history.cursor, 3n)
})

test('confirms an outbox entry only when sender, receiver, ID and content match', () => {
  const pending = [{ peer: 'bob', msgId: 'send-id', content: '你好', timestampMs: 0, state: 'sending' as const }]
  const receipt = message(1n, 'send-id')
  assert.deepEqual(recordReceipt(pending, { ...receipt, from: 'bob', to: 'alice' }, 'alice'), pending)
  assert.deepEqual(recordReceipt(pending, { ...receipt, content: '其他内容' }, 'alice'), pending)
  assert.deepEqual(recordReceipt(pending, receipt, 'alice'), [])
})

test('retained windows protect the active chat and cap cold histories', () => {
  const cold = Array.from({ length: 12 }, (_, i) => String(i))
  const history = { messages: Array.from({ length: 300 }, (_, i) => message(BigInt(i + 1))), cursor: 300n }
  const windows = Object.fromEntries([...cold, 'selected'].map(id => [id, history]))
  const kept = retain(windows, 'selected', cold)
  assert.equal(Object.keys(kept).length, 10)
  assert.equal(kept.selected.messages.length, 300)
  assert.equal(kept['0'].messages[0].seq, 101n)
  assert.equal(kept['10'], undefined)
})
