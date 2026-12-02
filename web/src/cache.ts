import { emptyHistory, mergeHistory, recordReceipt, type History, type Pending } from './history.ts'
import type { Message } from './protocol.ts'

type Row = { id: string; history: History; pending: Pending[] }
type Draft = { id: string; peer: string; draft: string }
const empty = (id: string): Row => ({ id, history: emptyHistory, pending: [] })

function result<T>(request: IDBRequest<T>) {
  return new Promise<T>((resolve, reject) => {
    request.onsuccess = () => resolve(request.result)
    request.onerror = () => reject(request.error)
  })
}

export async function openCache(uid: string, scope = '') {
  const request = indexedDB.open(JSON.stringify(['im', scope, uid]), 1)
  request.onupgradeneeded = () => {
    for (const name of ['rows', 'drafts']) request.result.createObjectStore(name, { keyPath: 'id' })
  }
  const db = await result(request)
  db.onversionchange = () => db.close()

  // Read-modify-write in one transaction so another tab cannot overwrite receipts.
  function change(id: string, update?: (row: Row) => Row | null, draft?: Draft | null, sentDraft?: string) {
    return new Promise<void>((resolve, reject) => {
      const tx = db.transaction(['rows', 'drafts'], 'readwrite')
      tx.oncomplete = () => resolve()
      tx.onabort = () => reject(tx.error)
      const drafts = tx.objectStore('drafts')
      if (sentDraft !== undefined) {
        const current = drafts.get(id)
        current.onsuccess = () => {
          if (current.result?.draft === sentDraft) drafts.delete(id)
        }
      }
      if (draft === null) drafts.delete(id)
      if (draft) drafts.put(draft)
      if (!update) return
      const rows = tx.objectStore('rows')
      const get = rows.get(id)
      get.onsuccess = () => {
        const row = update(get.result ?? empty(id))
        if (row) rows.put(row)
        else rows.delete(id)
      }
    })
  }

  return {
    close: () => db.close(),
    async read() {
      const tx = db.transaction(['rows', 'drafts'])
      const [rows, drafts]: [Row[], Draft[]] = await Promise.all([
        result(tx.objectStore('rows').getAll()), result(tx.objectStore('drafts').getAll()),
      ])
      const byID = new Map(rows.map(row => [row.id, { ...row, peer: '', draft: '' }]))
      for (const draft of drafts) byID.set(draft.id, { ...(byID.get(draft.id) ?? empty(draft.id)), ...draft })
      return [...byID.values()]
    },
    forget: (id: string) => change(id, () => null, null),
    draft: (id: string, draft: string, peer = '') => change(id, undefined, draft ? { id, draft, peer } : null),
    enqueue: (id: string, entry: Pending, draft = entry.content) => change(id, row => ({
      ...row, pending: [...row.pending, { ...entry, state: 'unconfirmed' }],
    }), undefined, draft),
    reject: (id: string, msgId: string) => change(id, row => ({
      ...row, pending: row.pending.map(item => item.msgId === msgId ? { ...item, state: 'rejected' } : item),
    })),
    discard: (id: string, msgId: string) => change(id, row => ({
      ...row, pending: row.pending.filter(item => item.msgId !== msgId),
    })),
    receive: (id: string, messages: Message[], synced: boolean, since: bigint) => change(id, row => ({
      id, history: mergeHistory(row.history, messages, synced && row.history.cursor >= since),
      pending: messages.reduce((pending, message) => recordReceipt(pending, message, uid), row.pending),
    })),
  }
}
