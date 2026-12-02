import assert from 'node:assert/strict'
import { test } from 'node:test'
import { mergeHistory, recordReceipt } from '../src/history.ts'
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
