import Dexie from 'dexie'
import { recordReceipt, type History, type Pending } from './history.ts'
import { directPeer, type Message } from './protocol.ts'

export type Page = { messages: Message[]; hasMore: boolean }
type Legacy = { id: string; history: History; pending: Pending[] }
type Draft = { id: string; peer: string; draft: string }
type Meta = { id: string; cursor: bigint; peer: string; touched: number; bytes: number }
type Stored = { id: string; key: string; message: Message }
type Range = { id: string; before: string; keys: string[]; hasMore: boolean }
const key = (seq: bigint) => seq.toString().padStart(20, '0')
const size = (m: Message) => 256 + 2 * (m.content.length + m.to.length + m.from.length + m.msgId.length)
const budget = 100 * 1024 * 1024

export async function openCache(uid: string, scope = '') {
  const db = new Dexie(JSON.stringify(['im', scope, uid]))
  async function put(id: string, batch: Message[], cursor: bigint) {
    const old = await meta.get(id)
    const records = batch.map(message => ({ id, key: key(message.seq), message }))
    const present = await messages.bulkGet(records.map(m => [id, m.key]))
    const bytes = records.reduce((sum, row, i) => sum + (present[i] ? 0 : size(row.message)), old?.bytes ?? 0)
    if (records.length) await messages.bulkPut(records)
    const peer = old?.peer || (batch.length && directPeer(batch[0], uid)) || ''
    await meta.put({ id, peer, cursor, bytes, touched: Date.now() })
  }

  // Dexie stores versions in tenths. The original native database is version 1.
  db.version(0.1).stores({ rows: 'id', drafts: 'id' })
  db.version(2).stores({ meta: 'id,touched', messages: '[id+key],id', ranges: '[id+before],id', outbox: 'msgId,id' })
    .upgrade(async tx => {
      let after: string | undefined
      const rows = tx.table<Legacy, string>('rows')
      for (;;) {
        const row: Legacy | undefined = await (after === undefined ? rows.toCollection() : rows.where('id').above(after)).first()
        if (!row) break
        const { id, history, pending } = row
        for (let i = 0; i < history.messages.length; i += 500) {
          await put(id, history.messages.slice(i, i + 500), history.cursor)
        }
        for (const item of pending) await outbox.put({ ...item, id })
        // Only the certified prefix of a legacy timeline is usable for pagination.
        const settled = history.messages.filter(m => m.seq <= history.cursor)
        let before = 0n
        for (let end = settled.length; end > 0; end -= 50) {
          const page = settled.slice(Math.max(0, end - 50), end)
          await ranges.put({ id, before: key(before), keys: page.map(m => key(m.seq)), hasMore: end > 50 })
          before = page[0].seq
        }
        after = id
      }
    })
  db.version(3).stores({ rows: null })
  const meta = db.table<Meta, string>('meta')
  const messages = db.table<Stored, [string, string]>('messages')
  const ranges = db.table<Range, [string, string]>('ranges')
  const outbox = db.table<Pending & { id: string }, string>('outbox')
  const drafts = db.table<Draft, string>('drafts')

  await db.open()

  async function evict(id: string) {
    await messages.where('id').equals(id).delete()
    await ranges.where('id').equals(id).delete()
    await meta.delete(id)
  }

  function trim(max = budget) {
    return db.transaction('rw', meta, messages, ranges, async () => {
      const all = await meta.orderBy('touched').toArray()
      let bytes = all.reduce((sum, row) => sum + row.bytes, 0)
      for (const row of all) {
        if (bytes <= max) break
        await evict(row.id)
        bytes -= row.bytes
      }
    })
  }

  async function write(id: string, batch: Message[], synced: boolean, since: bigint, range?: Range) {
    await db.transaction('rw', meta, messages, ranges, outbox, async () => {
      let cursor = (await meta.get(id))?.cursor ?? 0n
      const previous = cursor
      const last = batch.at(-1)?.seq ?? 0n
      // A tail snapshot establishes a new baseline. Older pages never certify forward progress.
      if ((range?.before === key(0n) || (synced && cursor >= since)) && last > cursor) cursor = last
      if (!range) {
        const seqs = new Set(batch.map(m => m.seq))
        while (seqs.has(cursor + 1n) || await messages.get([id, key(cursor + 1n)])) cursor++
      }
      await put(id, batch, cursor)
      if (range && (range.before !== key(0n) || last >= previous)) await ranges.put(range)
      // Keep the latest 50 certified keys addressable after a push or SYNC.
      // Never cross the original page boundary into disconnected cached history.
      if (!range && cursor > previous) {
        const tail = await ranges.get([id, key(0n)])
        if (tail || previous === 0n) {
          const lower = tail?.keys[0] ?? key(0n)
          const found = await messages.where('[id+key]').between([id, lower], [id, key(cursor)], true, true)
            .reverse().limit(51).primaryKeys()
          await ranges.put({ id, before: key(0n), hasMore: !!tail?.hasMore || found.length > 50,
            keys: found.slice(0, 50).reverse().map(pair => pair[1]) })
        }
      }
      const pending = await outbox.where('id').equals(id).toArray()
      for (const m of batch) {
        const item = pending.find(p => p.msgId === m.msgId)
        if (item && !recordReceipt([item], m, uid).length) await outbox.delete(item.msgId)
      }
    })
    if (range || ++writes >= 100) { writes = 0; await trim() }
  }
  let writes = 0

  await trim()
  return {
    close: () => db.close(),
    trim,
    async read() {
      const [index, saved, pending] = await db.transaction('r', meta, drafts, outbox, () =>
        Promise.all([meta.toArray(), drafts.toArray(), outbox.toArray()]))
      const byID = new Map<string, Legacy & Draft>()
      function get(id: string) {
        if (!byID.has(id)) byID.set(id, { id, peer: '', draft: '', history: { cursor: 0n, messages: [] }, pending: [] })
        return byID.get(id)!
      }
      for (const m of index) {
        get(m.id).history.cursor = m.cursor
        get(m.id).peer = m.peer
      }
      for (const draft of saved) Object.assign(get(draft.id), draft)
      pending.sort((a, b) => a.timestampMs - b.timestampMs || a.msgId.localeCompare(b.msgId))
      for (const { id, ...entry } of pending) get(id).pending.push(entry)
      return [...byID.values()]
    },
    page: (id: string, before: bigint) => db.transaction('rw', ranges, messages, meta, async (): Promise<Page | undefined> => {
      const range = await ranges.get([id, key(before)])
      if (!range) return
      const rows = await messages.bulkGet(range.keys.map(k => [id, k]))
      if (rows.some(row => !row)) return
      await meta.update(id, { touched: Date.now() })
      return { messages: rows.map(row => row!.message), hasMore: range.hasMore }
    }),
    savePage: (id: string, before: bigint, page: Page) => write(id, page.messages, false, 0n, {
      id, before: key(before), keys: page.messages.map(m => key(m.seq)), hasMore: page.hasMore,
    }),
    forget: (id: string) => db.transaction('rw', ranges, messages, meta, drafts, outbox, async () => {
      await evict(id)
      await drafts.delete(id)
      await outbox.where('id').equals(id).delete()
    }),
    draft: async (id: string, draft: string, peer = '') => draft ? drafts.put({ id, draft, peer }) : drafts.delete(id),
    enqueue: (id: string, entry: Pending, draft = entry.content) => db.transaction('rw', drafts, outbox, async () => {
      if ((await drafts.get(id))?.draft === draft) await drafts.delete(id)
      await outbox.add({ ...entry, id, state: 'unconfirmed' })
    }),
    reject: (id: string, msgId: string) => outbox.where({ id, msgId }).modify({ state: 'rejected' }),
    discard: (id: string, msgId: string) => outbox.where({ id, msgId }).delete(),
    receive: (id: string, batch: Message[], synced: boolean, since: bigint) => write(id, batch, synced, since),
  }
}
