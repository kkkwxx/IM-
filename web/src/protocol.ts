import protobuf from 'protobufjs'

export const TEXT = 1
export const SYSTEM = 2
export const CONTACTS_UPDATED = 13
export const MAX_MESSAGE_RUNES = 4096
export const USERNAME_BYTES = 32

export type Message = {
  msgId: string
  type: number
  from: string
  to: string
  content: string
  timestampMs: number
  seq: bigint
  requestMsgId: string
  requestConvId: string
  retryable: boolean
  direct: boolean
}

type WireMessage = Omit<Message, 'timestampMs' | 'seq'> & { timestampMs: string; seq: string }
type WireFrame = {
  event?: RealtimeEvent
  message?: WireMessage
  syncResp?: { convId: string; messages: WireMessage[]; hasMore: boolean }
}

export type RealtimeEvent = {
  type: number; convId: string; uid: string; active: boolean
  presence?: { users: { uid: string; online: boolean }[] }
}

export type Frame =
  | { kind: 'event'; event: RealtimeEvent }
  | { kind: 'message'; message: Message }
  | { kind: 'sync'; convId: string; messages: Message[]; hasMore: boolean }
  | { kind: 'unknown' }

function readMessage(message: WireMessage): Message {
  return { ...message, timestampMs: Number(message.timestampMs), seq: BigInt(message.seq) }
}

export function createCodec(schema: string) {
  const frame = protobuf.parse(schema).root.lookupType('im.v1.Frame')
  const encode = (value: Record<string, unknown>) => frame.encode(frame.fromObject(value)).finish()

  return {
    watch(convIds: string[]) {
      return encode({ presenceSub: { convIds } })
    },
    typing(convId: string, active: boolean) {
      return encode({ typingReq: { convId, active } })
    },
    send(to: string, msgId: string, content: string, direct = true) {
      return encode({ message: { to, msgId, content, type: TEXT, direct } })
    },
    sync(convId: string, since: bigint) {
      return encode({ syncReq: { convId, since: since.toString(), limit: 100 } })
    },
    decode(bytes: Uint8Array): Frame {
      const value = frame.toObject(frame.decode(bytes), { longs: String, defaults: true }) as WireFrame
      if (value.event) return { kind: 'event', event: value.event }
      if (value.message) return { kind: 'message', message: readMessage(value.message) }
      if (value.syncResp) {
        const { convId, messages, hasMore } = value.syncResp
        return { kind: 'sync', convId, messages: messages.map(readMessage), hasMore }
      }
      return { kind: 'unknown' }
    },
  }
}

const utf8 = new TextEncoder()

export function byteLength(value: string) {
  return utf8.encode(value).length
}

function compareBytes(a: Uint8Array, b: Uint8Array) {
  for (let index = 0; index < Math.min(a.length, b.length); index++) {
    if (a[index] !== b[index]) return a[index] - b[index]
  }
  return a.length - b.length
}

function hex(bytes: Uint8Array) {
  return Array.from(bytes, (byte) => byte.toString(16).padStart(2, '0')).join('')
}

export function directConversationID(a: string, b: string) {
  const left = utf8.encode(a)
  const right = utf8.encode(b)
  if (a.includes(':') || b.includes(':')) {
    return compareBytes(left, right) > 0
      ? 'p2:' + hex(right) + ':' + hex(left)
      : 'p2:' + hex(left) + ':' + hex(right)
  }
  return compareBytes(left, right) > 0 ? 'p:' + b + ':' + a : 'p:' + a + ':' + b
}

export function directPeer(message: Pick<Message, 'from' | 'to' | 'direct'>, uid: string) {
  if (!message.direct && message.to.startsWith('g:')) return null
  if (message.from === uid) return message.to || null
  if (message.to === uid) return message.from || null
  return null
}

export function newMessageID() {
  return hex(crypto.getRandomValues(new Uint8Array(8)))
}
