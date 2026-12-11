import type { Conversation } from './auth.ts'

export type Preview = { seq: bigint; timestampMs: number; content: string; from: string }

export function preview(c: Conversation, local?: Preview) {
  return local && (!c.last || local.seq > c.last.seq) ? local : c.last
}

function activity(c: Conversation) {
  return c.last?.timestampMs ?? (c.group ? Date.parse(c.group.created_at) : 0)
}

export function rank(a: Conversation, b: Conversation) {
  return Number(!!b.pinned) - Number(!!a.pinned) || activity(b) - activity(a) || a.id.localeCompare(b.id)
}

export function alerts(list: Conversation[]) {
  return list.reduce((count, c) => count + (c.muted ? 0 : c.unread ?? 0), 0)
}

// Live pushes can arrive ahead of the settled summary. Count only that suffix.
export function withLive(c: Conversation, messages: Preview[], uid: string, loaded = true) {
  const through = c.last?.seq ?? 0n
  let unread = c.unread ?? 0
  for (let i = messages.length - 1; loaded && i >= 0 && messages[i].seq > through; i--) {
    if (messages[i].from !== uid) unread++
  }
  return { ...c, unread, last: preview(c, messages.at(-1)) }
}

export function readThrough(c: Conversation, seen: bigint) {
  if (!c.last || !c.unread || seen <= (c.read ?? 0n)) return 0n
  return seen < c.last.seq ? seen : c.last.seq
}
