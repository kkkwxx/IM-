import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import { test } from 'node:test'
import { createCodec, directConversationID, directPeer } from '../src/protocol.ts'

const codec = createCodec(readFileSync(new URL('../../api/proto/im/v1/im.proto', import.meta.url), 'utf8'))

test('uses Go conversation keys for ordinary, colon and Unicode usernames', () => {
  assert.equal(directConversationID('bob', 'alice'), 'p:alice:bob')
  assert.equal(directConversationID('g:alice', 'bob'), 'p2:626f62:673a616c696365')
  assert.equal(directConversationID('😀', '\uE000'), 'p:\uE000:😀')
})

test('distinguishes a direct username starting with g: from group traffic', () => {
  const msg = { from: 'alice', to: 'g:bob', direct: false }
  assert.equal(directPeer(msg, 'alice'), null)
  assert.equal(directPeer({ ...msg, direct: true }, 'alice'), 'g:bob')
})

test('encodes a binary sync frame without rounding its uint64 cursor', () => {
  const bytes = codec.sync('p:alice:bob', 9007199254740993n)
  assert.equal(Buffer.from(bytes).toString('hex'), '12180a0b703a616c6963653a626f621081808080808080101864')
})

test('preserves the direct flag and client message ID on the wire', () => {
  const msg = codec.decode(codec.send('g:bob', '0123456789abcdef', '你好'))
  assert.equal(msg.kind, 'message')
  if (msg.kind !== 'message') return
  assert.equal(msg.message.to, 'g:bob')
  assert.equal(msg.message.content, '你好')
  assert.equal(msg.message.msgId, '0123456789abcdef')
  assert.equal(msg.message.direct, true)
})
