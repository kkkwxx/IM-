import assert from 'node:assert/strict'
import { test } from 'node:test'
import { AuthSession } from '../src/auth.ts'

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
