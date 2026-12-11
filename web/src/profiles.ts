import { useCallback, useEffect, useRef, useState } from 'react'
import type { AuthSession, Profile } from './auth.ts'

export type Profiles = ReadonlyMap<string, Profile>
const refreshAfter = 60_000
const retryAfter = 15_000
const batchSize = 100

export function displayName(uid: string, profile?: Profile) {
  return profile?.nickname || uid
}

export function displayUID(uid: string) {
  const distinguish = uid.trim() !== uid || /"|\p{Cc}|\s{2}/u.test(uid)
  return '@' + (distinguish ? JSON.stringify(uid) : uid)
}

function restoreProfiles(key: string): Profiles {
  try {
    const stored = JSON.parse(window.sessionStorage.getItem(key) ?? '[]') as Profile[]
    return new Map(stored.filter(p => p && typeof p.uid === 'string' &&
      typeof p.nickname === 'string' && typeof p.avatar_url === 'string').map(p => [p.uid, p]))
  } catch {
    return new Map()
  }
}

export function useProfiles(auth: AuthSession, uid: string, needed: readonly string[]) {
  const key = JSON.stringify(['im.profiles', import.meta.env.IM_CACHE_SCOPE, uid])
  const [profiles, setProfiles] = useState(() => restoreProfiles(key))
  const life = useRef<AbortController | null>(null)
  const freshness = useRef(new Map<string, { until: number }>())
  const queued = useRef(new Set<string>())
  const active = useRef<AbortSignal | null>(null)
  const ownRead = useRef<AbortSignal | null>(null)
  const ownVersion = useRef(0)

  useEffect(() => {
    const controller = new AbortController()
    life.current = controller
    return () => {
      controller.abort()
      queued.current.clear()
      freshness.current.clear()
      life.current = null
    }
  }, [auth, uid])

  useEffect(() => {
    try {
      const cached = Array.from(profiles.values()).filter(profile => profile.uid !== uid).slice(-1000)
      const own = profiles.get(uid)
      if (own) cached.push(own)
      window.sessionStorage.setItem(key, JSON.stringify(cached))
    } catch {
      // Display can still use the in-memory cache when storage is unavailable.
    }
  }, [key, profiles, uid])

  const store = useCallback((updates: readonly Profile[]) => {
    setProfiles(current => {
      let next: Map<string, Profile> | undefined
      for (const profile of updates) {
        const previous = current.get(profile.uid)
        if (previous?.nickname === profile.nickname && previous?.avatar_url === profile.avatar_url) continue
        next ??= new Map(current)
        next.delete(profile.uid)
        next.set(profile.uid, profile)
      }
      return next ?? current
    })
  }, [])

  const remember = useCallback((profile: Profile) => {
    if (profile.uid === uid) ownVersion.current++
    freshness.current.set(profile.uid, { until: Date.now() + refreshAfter })
    store([profile])
  }, [store, uid])

  const refresh = useCallback((force = false) => {
    const signal = life.current?.signal
    if (!signal || signal.aborted) return
    const now = Date.now()
    if (ownRead.current !== signal && (force || (freshness.current.get(uid)?.until ?? 0) <= now)) {
      ownRead.current = signal
      const requestedVersion = ownVersion.current
      void auth.profile(signal).then(profile => {
        if (!signal.aborted && ownVersion.current === requestedVersion) remember(profile)
      }).catch(() => {
        if (!signal.aborted && ownVersion.current === requestedVersion) freshness.current.set(uid, { until: Date.now() + retryAfter })
      }).finally(() => {
        if (ownRead.current === signal) ownRead.current = null
      })
    }
    for (const other of needed) {
      if (other && other !== uid && (force || (freshness.current.get(other)?.until ?? 0) <= now)) queued.current.add(other)
    }
    if (!queued.current.size || active.current === signal) return
    active.current = signal
    void (async () => {
      try {
        while (!signal.aborted && queued.current.size) {
          const batch = Array.from(queued.current).slice(0, batchSize)
          const request = { until: Date.now() + refreshAfter }
          for (const other of batch) {
            queued.current.delete(other)
            freshness.current.set(other, request)
          }
          try {
            const { users } = await auth.profiles(batch, signal)
            if (!signal.aborted) store(users.filter(profile => freshness.current.get(profile.uid) === request))
          } catch {
            if (signal.aborted) return
            for (const other of batch) {
              if (freshness.current.get(other) === request) freshness.current.set(other, { until: Date.now() + retryAfter })
            }
            queued.current.clear()
          }
        }
      } finally {
        if (active.current === signal) active.current = null
      }
    })()
  }, [auth, needed, remember, store, uid])

  useEffect(() => {
    refresh()
    const onFocus = () => refresh()
    const onOnline = () => refresh(true)
    window.addEventListener('focus', onFocus)
    window.addEventListener('online', onOnline)
    return () => {
      window.removeEventListener('focus', onFocus)
      window.removeEventListener('online', onOnline)
    }
  }, [refresh])

  return { profiles, remember, refresh }
}
