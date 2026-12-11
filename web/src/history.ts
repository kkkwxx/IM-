import type { Message } from './protocol.ts'

export type History = { messages: Message[]; cursor: bigint }
export const emptyHistory: History = { messages: [], cursor: 0n }

export type Pending = {
  group?: boolean
  peer: string
  msgId: string
  content: string
  timestampMs: number
  state: 'sending' | 'unconfirmed' | 'rejected'
}

export function mergeHistory(history: History, incoming: Message[], fromSync: boolean): History {
  const bySeq = new Map(history.messages.map((message) => [message.seq, message]))
  let cursor = history.cursor
  for (const message of incoming) {
    if (message.seq === 0n) continue
    bySeq.set(message.seq, message)
    // A sync page certifies coverage through its last returned sequence, including closed gaps.
    if (fromSync && message.seq > cursor) cursor = message.seq
  }
  while (bySeq.has(cursor + 1n)) cursor += 1n
  const messages = Array.from(bySeq.values()).sort((a, b) => a.seq < b.seq ? -1 : a.seq > b.seq ? 1 : 0)
  return { messages, cursor }
}

export function recordReceipt(pending: Pending[], receipt: Message, uid: string) {
  if (receipt.from !== uid || receipt.seq === 0n) return pending
  return pending.filter((entry) => (
    !!entry.group !== (!receipt.direct && receipt.to.startsWith("g:")) || entry.msgId !== receipt.msgId || entry.peer !== receipt.to || entry.content !== receipt.content
  ))
}

// Keep the current conversation intact and bound retained inactive windows.
export function retain(histories: Record<string, History>, active: string | undefined, recent: string[]) {
  const kept: Record<string, History> = {}
  for (const id of new Set([active, ...recent])) {
    if (!id || !histories[id]) continue
    const h = histories[id]
    kept[id] = id === active || h.messages.length <= 200 ? h : { ...h, messages: h.messages.slice(-200) }
    if (Object.keys(kept).length === 10) break
  }
  return kept
}
