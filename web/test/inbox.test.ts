import { test } from 'node:test'
import assert from 'node:assert/strict'
import { rank, preview, alerts, withLive, readThrough } from '../src/inbox.ts'

test('pins win over recent activity and muted conversations keep silent unread counts', () => {
  const a = { id: 'a', peer: 'a', pinned: true, unread: 2, muted: true, last: { timestampMs: 3, seq: 4n, content: 'a', from: 'a' } }
  const b = { ...a, id: 'b', pinned: false, muted: false, last: { ...a.last, timestampMs: 8 } }
  assert.equal([b, a].sort(rank)[0], a)
  assert.equal([b, { ...a, pinned: false }].sort(rank)[0], b)
  assert.equal(alerts([a, b]), 2)
  assert.equal(preview(a, { ...a.last, seq: 3n }), a.last)
  assert.equal(preview(a, { ...a.last, seq: 5n })?.seq, 5n)
})

test('read progress is bounded by both visible history and settlement', () => {
  const last = { seq: 9n, from: 'other', content: 'hi', timestampMs: 3 }
  const c = { id: 'p:a:b', peer: 'b', read: 4n, last, unread: 2 }
  assert.equal(readThrough(c, 7n), 7n)
  assert.equal(readThrough(c, 11n), 9n)
  assert.equal(readThrough(c, 3n), 0n)
  assert.equal(withLive({ id: c.id, peer: c.peer }, [last], 'me', false).unread, 0)
  assert.equal(withLive(c, [last, { ...last, seq: 10n }, { ...last, seq: 11n, from: 'me' }], 'me').unread, 3)
})
