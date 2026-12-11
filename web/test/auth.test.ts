import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AuthSession } from '../src/auth.ts'
import { displayUID } from '../src/profiles.ts'

function testStorage() {
  const values = new Map<string, string>()
  return {
    getItem: (key: string) => values.get(key) ?? null,
    setItem: (key: string, value: string) => values.set(key, value),
    removeItem: (key: string) => values.delete(key),
  }
}

const token = 'header.' + Buffer.from(JSON.stringify({ uid: '阿丽丝' })).toString('base64url') + '.sig'

test('restores the canonical account UID and never saves the password', async () => {
  const storage = testStorage()
  const request: typeof fetch = async (path, init) => {
    assert.equal(path, '/api/login')
    assert.deepEqual(JSON.parse(String(init?.body)), { username: 'Alice', password: 'pass-123' })
    return Response.json({ access_token: token, refresh_token: 'next-token', expires_in: 7200 })
  }
  const auth = new AuthSession(storage, request)
  await auth.login('Alice', 'pass-123')
  const restored = new AuthSession(storage, request)
  assert.equal(restored.getUID(), '阿丽丝')
  assert.equal(await restored.accessToken(), token)
  assert.doesNotMatch(storage.getItem('im.session') ?? '', /pass-123/)
  restored.logout()
  assert.equal(new AuthSession(storage, request).getUID(), null)
})

test('reuses a single in-flight token refresh for HTTP and WebSocket', async () => {
  const storage = testStorage()
  let refreshes = 0
  const request: typeof fetch = async (path) => {
    if (path === '/api/login') {
      return Response.json({ access_token: token, refresh_token: 'first', expires_in: 1 })
    }
    assert.equal(path, '/api/refresh')
    refreshes++
    return Response.json({ access_token: token, refresh_token: 'second', expires_in: 7200 })
  }
  const auth = new AuthSession(storage, request)
  await auth.login('Alice', 'pass-123')
  assert.deepEqual(await Promise.all([auth.accessToken(), auth.accessToken()]), [token, token])
  assert.equal(refreshes, 1)
})

test('inbox combines pages, preserves sequence precision and patches only the chosen switch', async () => {
  const calls: string[] = []
  const request: typeof fetch = async (path, init) => {
    if (path === '/api/login') return Response.json({ access_token: token, refresh_token: 'next', expires_in: 7200 })
    assert.equal(new Headers(init?.headers).get('Authorization'), 'Bearer ' + token)
    calls.push(String(path))
    if (init?.method === 'PATCH') {
      assert.deepEqual(JSON.parse(String(init.body)), { conv_id: 'g:ab', muted: false })
      return new Response(null, { status: 204 })
    }
    const common = { pinned: false, muted: true, unread: 1, read_seq: '9007199254740992',
      last_seq: '9007199254740993', sender: 'bob', preview: 'hello', timestamp_ms: 42 }
    if (calls.length === 1) return Response.json({
      conversations: [{ ...common, conv_id: 'g:ab', group: { id: 'ab', name: '项目', status: 0 } }],
      next_cursor: 'g:ab',
    })
    return Response.json({ conversations: [{ ...common, conv_id: 'p:bob:阿丽丝', peer_uid: 'bob' }] })
  }
  const session = new AuthSession(testStorage(), request)
  await session.login('阿丽丝', 'test')
  const signal = new AbortController().signal
  const result = await session.conversations(signal)
  assert.deepEqual(result.map(c => c.peer), ['g:ab', 'bob'])
  assert.equal(result[0].last?.seq, 9007199254740993n)
  assert.equal(result[1].read, 9007199254740992n)
  await session.patchInbox(result[0].id, { muted: false }, signal)
  assert.deepEqual(calls, ['/api/inbox?', '/api/inbox?after=g%3Aab', '/api/inbox'])
})

test('profile requests preserve picked UIDs, cursor and raw avatar bytes', async () => {
  const profile = { uid: '阿丽丝', nickname: '小丽', avatar_url: '/avatars/abc' }
  const image = new File([Uint8Array.of(137, 80, 78, 71)], 'avatar.png', { type: 'image/png' })
  const request: typeof fetch = async (path, init) => {
    if (path === '/api/login') return Response.json({ access_token: token, refresh_token: 'next', expires_in: 7200 })
    const headers = new Headers(init?.headers)
    assert.equal(headers.get('Authorization'), 'Bearer ' + token)
    const url = new URL(String(path), 'http://example.test')
    switch (url.pathname) {
      case '/api/me':
        if (init?.method === 'PATCH') assert.deepEqual(JSON.parse(String(init.body)), { nickname: '小丽' })
        else assert.equal(init?.method, 'GET')
        return Response.json(profile)
      case '/api/me/avatar':
        if (init?.method === 'PUT') {
          assert.equal(headers.get('Content-Type'), 'image/png')
          assert.equal(init.body, image)
        } else assert.equal(init?.method, 'DELETE')
        return Response.json(profile)
      case '/api/users/profiles':
        assert.equal(init?.method, 'POST')
        assert.deepEqual(JSON.parse(String(init.body)), { uids: ['阿丽丝'] })
        return Response.json({ users: [profile] })
      case '/api/users/search':
        assert.equal(init?.method, 'GET')
        assert.equal(url.searchParams.get('q'), '小 &')
        assert.equal(url.searchParams.get('after'), 'next+=')
        return Response.json({ users: [profile], next_cursor: 'last' })
      default: throw new Error('Unexpected request to ' + path)
    }
  }
  const auth = new AuthSession(testStorage(), request)
  await auth.login('阿丽丝', 'test')
  const signal = new AbortController().signal
  assert.deepEqual(await auth.profile(signal), profile)
  assert.deepEqual(await auth.setNickname('小丽', signal), profile)
  assert.deepEqual(await auth.uploadAvatar(image, signal), profile)
  assert.deepEqual(await auth.removeAvatar(signal), profile)
  assert.deepEqual(await auth.profiles(['阿丽丝'], signal), { users: [profile] })
  assert.deepEqual(await auth.searchUsers('小 &', 'next+=', signal), { users: [profile], next_cursor: 'last' })
})

test('profile requests end the session on a resource 401', async () => {
  const request: typeof fetch = async path => {
    if (path === '/api/login') return Response.json({ access_token: token, refresh_token: 'next', expires_in: 7200 })
    assert.equal(path, '/api/me')
    return new Response(null, { status: 401 })
  }
  const auth = new AuthSession(testStorage(), request)
  await auth.login('阿丽丝', 'test')
  await assert.rejects(async () => auth.profile(new AbortController().signal), { status: 401 })
  assert.equal(auth.getUID(), null)
})

test('contact actions submit the displayed string version and reconcile conflicts without another write', async () => {
  const calls: string[] = []
  const peer = { uid: '测试 & bob', nickname: 'Bob', avatar_url: '' }
  const incoming = { ...peer, state: 'pending', incoming: true, version: '9007199254740994' }
  const request: typeof fetch = async (path, init) => {
    if (path === '/api/login') return Response.json({ access_token: token, refresh_token: 'next', expires_in: 7200 })
    assert.equal(new Headers(init?.headers).get('Authorization'), 'Bearer ' + token)
    const url = new URL(String(path), 'http://example.test')
    assert.equal(url.pathname, '/api/contacts/relationship')
    calls.push(init?.method ?? '')
    if (init?.method === 'PUT') {
      assert.deepEqual(JSON.parse(String(init.body)), { uid: peer.uid, version: '9007199254740993', action: 'apply' })
      return Response.json({ error: 'stale_relation' }, { status: 409 })
    }
    assert.equal(url.searchParams.get('uid'), peer.uid)
    if (calls.length === 1) return Response.json({ ...peer, state: 'none', incoming: false, version: '9007199254740993' })
    return Response.json(incoming)
  }
  const auth = new AuthSession(testStorage(), request)
  await auth.login('阿丽丝', 'test')
  const signal = new AbortController().signal
  const displayed = await auth.contact(peer.uid, signal)
  assert.deepEqual(await auth.changeContact(displayed, 'apply', signal), { contact: incoming, reconciled: true })
  assert.deepEqual(calls, ['GET', 'PUT', 'GET'])
})

test('user search sends a literal prefix and supports exact lookup for all-whitespace UIDs', async () => {
  const alice = { uid: 'alice', nickname: '', avatar_url: '' }
  const spaced = { ...alice, uid: ' alice' }
  const blank = { ...alice, uid: '  ' }
  const request: typeof fetch = async (path, init) => {
    if (path === '/api/login') return Response.json({ access_token: token, refresh_token: 'next', expires_in: 7200 })
    if (path === '/api/users/search?q=+ali') return Response.json({ users: [spaced, alice], next_cursor: 'next' })
    assert.equal(path, '/api/users/profiles')
    const { uids } = JSON.parse(String(init?.body))
    assert.deepEqual(uids, ['  '])
    return Response.json({ users: [blank] })
  }
  const auth = new AuthSession(testStorage(), request)
  await auth.login('阿丽丝', 'test')
  const signal = new AbortController().signal
  assert.deepEqual(await auth.searchUsers(' ali', '', signal), { users: [spaced, alice], next_cursor: 'next' })
  assert.deepEqual(await auth.searchUsers('  ', '', signal), { users: [blank] })
})

test('quoted and whitespace usernames have distinct labels', () => {
  const uids = ['alice', ' alice', '" alice"', 'alice\nbob']
  assert.equal(new Set(uids.map(displayUID)).size, uids.length)
  assert.equal(displayUID('alice\nbob'), '@"alice\\nbob"')
})
