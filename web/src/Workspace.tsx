import { Fragment, useEffect, useRef, useState, useSyncExternalStore, type FormEvent } from 'react'
import {
  UsersRound, Activity, ChevronLeft, LogOut, MessageCircle, MessageSquarePlus, MessagesSquare,
  PanelRight, RefreshCw, Search, Send, X,
} from 'lucide-react'
import schema from '../../api/proto/im/v1/im.proto?raw'
import { Brand } from './AuthScreen.tsx'
import type { AuthSession, Conversation } from './auth.ts'
import { ChatSession } from './chat.ts'
import { emptyHistory, type History, type Pending } from './history.ts'
import { byteLength, createCodec, MAX_MESSAGE_RUNES, USERNAME_BYTES } from './protocol.ts'
import { GroupDetails, GroupForm } from './Groups.tsx'
import './workspace.css'

const title = (c: Conversation) => c.group?.name ?? c.peer
const kind = (c: Conversation) => !c.group ? '私聊' : c.group.status === 1 ? '已解散 · 只读' : '群聊'
const codec = createCodec(schema)
const timeFormatter = new Intl.DateTimeFormat('zh-CN', { hour: '2-digit', minute: '2-digit', hour12: false })
const dayFormatter = new Intl.DateTimeFormat('zh-CN', { month: 'short', day: 'numeric' })
const timeText = (time: number) => time > 0 ? timeFormatter.format(time) : ''
const connectionLabels = { connecting: '连接中', connected: '实时连接', reconnecting: '正在重连' }
const desktopDetails = window.matchMedia('(min-width: 1024px)')

function subscribeDetailsViewport(onChange: () => void) {
  desktopDetails.addEventListener('change', onChange)
  return () => desktopDetails.removeEventListener('change', onChange)
}

function Avatar({ uid }: { uid: string }) {
  const tones = ['sage', 'sky', 'peach', 'lilac']
  const characters = Array.from(uid)
  const tone = tones[characters.reduce((sum, char) => sum + char.codePointAt(0)!, 0) % tones.length]
  const names = uid.split(/[\s_.-]+/u).filter(Boolean)
  const initials = names.length > 1 ? names.slice(0, 2).map((name) => Array.from(name)[0]).join('') : characters[0]
  return <span className={'avatar ' + tone} aria-hidden>{initials?.toUpperCase()}</span>
}

function NewChat({ close, select }: { close: () => void; select: (peer: string) => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [peer, setPeer] = useState('')
  const [error, setError] = useState('')
  useEffect(() => { dialog.current?.showModal() }, [])

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (!peer || byteLength(peer) > USERNAME_BYTES) {
      setError('请输入有效的用户名。')
      return
    }
    select(peer)
    close()
  }

  return (
    <dialog className="new-chat" ref={dialog} onCancel={close} aria-labelledby="new-chat-title">
      <form onSubmit={submit}>
        <header>
          <span className="dialog-mark"><MessageSquarePlus size={22} aria-hidden /></span>
          <button className="icon-button" type="button" onClick={close} aria-label="关闭"><X size={19} /></button>
        </header>
        <h2 id="new-chat-title">发起私聊</h2>
        <p>输入对方注册时使用的用户名。</p>
        <label htmlFor="peer">对方用户名</label>
        <input autoFocus id="peer" required placeholder="输入用户名" value={peer} onChange={(event) => {
          setPeer(event.target.value)
          setError('')
        }} />
        {error && <p className="form-feedback error" role="alert">{error}</p>}
        <footer><button className="secondary" type="button" onClick={close}>取消</button>
          <button className="primary" type="submit">打开会话</button></footer>
      </form>
    </dialog>
  )
}

export function Workspace({ uid, auth }: { uid: string; auth: AuthSession }) {
  const [chat] = useState(() => new ChatSession(uid, auth, codec))
  const state = useSyncExternalStore(chat.subscribe, chat.snapshot)
  const [newChat, setNewChat] = useState(false)
  const [query, setQuery] = useState('')
  const [details, setDetails] = useState({ desktop: true, compact: false })
  const [createGroup, setCreateGroup] = useState(false)
  const [filter, setFilter] = useState('全部')
  const wide = useSyncExternalStore(subscribeDetailsViewport, () => desktopDetails.matches)
  const detailsMode = wide ? 'desktop' : 'compact'
  const detailsOpen = details[detailsMode] && (wide || !state.removed)
  const setDetailsOpen = (open: boolean) => setDetails((current) => ({ ...current, [detailsMode]: open }))
  useEffect(() => {
    chat.start()
    return () => chat.stop()
  }, [chat])

  useEffect(() => {
    if (state.removed) setDetails(current => ({ ...current, compact: false }))
  }, [state.removed])

  const selected = state.selected
  const selectedID = selected?.id ?? ''
  const history = state.histories[selectedID] ?? emptyHistory
  const pending = state.pending.filter(item => chat.entryID(item) === selectedID)
  const list = state.conversations.map(conversation => ({
    ...conversation,
    last: state.histories[conversation.id]?.messages.at(-1),
    waiting: state.pending.some(entry => chat.entryID(entry) === conversation.id),
  })).sort((a, b) => (b.last?.timestampMs ?? 0) - (a.last?.timestampMs ?? 0) || title(a).localeCompare(title(b)))
    .filter(c => (filter === '全部' || !!c.group === (filter === '群聊')) &&
      (title(c) + ' ' + (c.group?.id ?? '')).toLowerCase().includes(query.trim().toLowerCase()))
  function showAll() { setFilter('全部'); setQuery('') }

  return (
    <main className={'workspace' + (selected ? ' showing-chat' : '') + (wide && detailsOpen ? ' with-details' : '')}>
      <div className="workspace-sidebar">
        <nav className="rail" aria-label="工作台">
          <Brand />
          <button className="rail-button rail-current" type="button" aria-label="会话列表" title="会话列表"
            onClick={() => chat.select(null)}><MessageCircle size={19} /></button>
          <div className="rail-bottom">
            <button className="rail-button" type="button" aria-label="退出登录" title="退出登录"
              onClick={() => auth.logout()}><LogOut size={18} /></button>
            <div className="rail-account" title={uid}><Avatar uid={uid} /></div>
          </div>
        </nav>
        <aside className="sidebar" aria-label="会话列表">
          <header className="list-heading">
            <div><h1>会话</h1><p title={uid}>@{uid}</p></div>
            <button className="icon-button create-group" type="button" disabled={!state.ready} onClick={() => setCreateGroup(true)}
              aria-label="创建群聊" title="创建群聊"><UsersRound size={19} /></button>
            <button disabled={!state.ready} className="square-primary" type="button" onClick={() => setNewChat(true)}
              aria-label="发起私聊" title="发起私聊"><MessageSquarePlus size={19} /></button>
          </header>
          <label className="search-field"><Search size={16} aria-hidden />
            <input aria-label="搜索会话" placeholder="搜索会话" value={query} onChange={(event) => setQuery(event.target.value)} />
          </label>
          <div className="list-caption"><div className="filters">{['全部', '私聊', '群聊'].map(label =>
            <button key={label} aria-pressed={label === filter} onClick={() => setFilter(label)}>{label}</button>)}</div>
            <button className="icon-button" type="button" aria-label="刷新会话" title="刷新会话"
              onClick={() => void chat.refreshConversations()}><RefreshCw size={15} /></button></div>
          {state.removed && <p className="list-note" role="status">该群已关闭或暂时无法访问。</p>}
          {state.groupError && <p className="list-note error">群列表更新失败，请刷新。</p>}
          {state.listError && <p className="list-note error" role="alert">会话加载失败，请重试。</p>}
          {!state.loaded && <p className="list-note" role="status">正在加载会话…</p>}
          {state.loaded && !state.listError && list.length === 0 &&
            <p className="list-note">{query ? '没有匹配的会话' : '暂无会话'}</p>}
          <ul className="conversation-list">
            {list.map(c => <li key={c.id}>
              <button className={'conversation' + (c.id === selectedID ? ' selected' : '')}
                aria-current={c.id === selectedID ? 'true' : undefined} type="button" onClick={() => chat.select(c)}>
                <Avatar uid={title(c)} />
                <span className="conversation-copy">
                  <strong title={title(c)}>{c.group && <UsersRound size={14} aria-label="群聊" />} {title(c)}</strong>
                  <span className="conversation-preview">
                    <small>{c.group?.status === 1 ? kind(c) : c.waiting ? '有未完成的发送' : state.drafts[c.id]
                      ? '[草稿] ' + state.drafts[c.id] : c.last?.content || kind(c)}</small>
                    {c.last?.timestampMs ? <time>{timeText(c.last.timestampMs)}</time> : null}
                  </span>
                </span>
              </button>
            </li>)}
          </ul>
        </aside>
      </div>
      <section className="chat-area" aria-label={selected ? title(selected) + ' · ' + kind(selected) : '聊天'}>
        <header className="chat-header">
          {selected && <button type="button" className="icon-button back-button" aria-label="返回会话列表"
            onClick={() => chat.select(null)}><ChevronLeft size={23} /></button>}
          {selected ? <><div className="header-avatar"><Avatar uid={title(selected)} /></div>
            <div className="chat-heading"><h2 title={title(selected)}>{title(selected)}</h2><p>{kind(selected)}</p></div></>
            : <div className="chat-heading"><h2>IM 工作台</h2></div>}
          <button className="connection-badge" type="button" aria-expanded={detailsOpen}
            aria-controls={detailsOpen ? 'conversation-details' : undefined} title="会话详情与连接状态"
            onClick={() => setDetailsOpen(!detailsOpen)}>
            <span className={'connection-dot ' + state.connection} />
            {connectionLabels[state.connection]}
            <PanelRight size={15} aria-hidden />
          </button>
        </header>
        <div className="chat-surface">
          {state.storageError && <p role="alert" className="timeline-note error">本地保存失败。请检查浏览器存储权限或空间，复制草稿后刷新。未能保存的消息不会发送。</p>}
          {selected ? <ChatPane key={selectedID} uid={uid} peer={title(selected)}
            readOnly={selected.group?.status === 1} discard={item => void chat.discard(item)} history={history}
            pending={pending} syncing={state.syncing.has(selectedID)} connected={state.connection === 'connected'}
            draft={state.drafts[selectedID] ?? ''} setDraft={value => chat.draft(selected, value)}
            error={state.errors[selectedID]} send={(message) => chat.send(selected, message)} retry={(id) => chat.retry(id)} />
            : <div className="empty-chat">
              <span className="empty-art"><MessagesSquare size={40} strokeWidth={1.6} aria-hidden /></span>
              <h2>开始一段对话</h2>
              <p>选择已有会话，或开启新的私聊和群聊。</p>
              <div className="start-actions"><button disabled={!state.ready} className="secondary" onClick={() => setCreateGroup(true)}><UsersRound size={18} />创建群聊</button>
              <button disabled={!state.ready} className="primary" type="button" onClick={() => setNewChat(true)}>
                <MessageSquarePlus size={18} aria-hidden /> 发起私聊
              </button></div>
            </div>}
        </div>
      </section>
      {detailsOpen && <ConversationDetails key={wide ? 'panel' : 'dialog'} modal={!wide}
        selected={selected} auth={auth} chat={chat} history={history} connection={state.connection} syncing={state.syncing.has(selectedID)}
        unconfirmed={(selected ? pending : state.pending).filter((item) => item.state === 'unconfirmed').length}
        close={() => setDetailsOpen(false)} />}
      {newChat && <NewChat close={() => setNewChat(false)} select={peer => { showAll(); chat.select(chat.direct(peer)) }} />}
      {createGroup && <GroupForm auth={auth} chat={chat} action={{ kind: 'create' }}
        close={success => { if (success) showAll(); setCreateGroup(false) }} />}
    </main>
  )
}

function ConversationDetails({ modal, selected, chat, auth, history, connection, syncing, unconfirmed, close }: {
  modal: boolean; selected: Conversation | null; auth: AuthSession; chat: ChatSession; history: History; connection: keyof typeof connectionLabels;
  syncing: boolean; unconfirmed: number; close: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    if (modal) dialog.current?.showModal()
  }, [modal])

  const peer = selected && title(selected)
  const body = <>
    <header className="details-heading">
      <h2 id="details-title">会话详情</h2>
      <button className="icon-button" type="button" onClick={close} aria-label="关闭详情" title="关闭详情"><X size={18} /></button>
    </header>
    {peer && <div className="details-profile">
      <Avatar uid={peer} />
      <strong title={peer}>{peer}</strong>
      <span>{selected && kind(selected)}</span>
    </div>}
    {selected?.group && <GroupDetails key={selected.id} group={selected.group} chat={chat} auth={auth} />}
    <section className="details-section" aria-label="消息概览">
      <h3><MessagesSquare size={16} aria-hidden />消息</h3>
      <dl className="details-stats">
        <div><dt>已加载</dt><dd>{peer ? history.messages.length : '—'}</dd></div>
        <div><dt>待确认</dt><dd>{unconfirmed}</dd></div>
      </dl>
    </section>
    <section className="details-section" aria-label="连接诊断">
      <h3><Activity size={16} aria-hidden />连接</h3>
      <dl className="details-connection">
        <div><dt>状态</dt><dd><span className={'connection-dot ' + connection} />{connectionLabels[connection]}</dd></div>
        <div><dt>同步水位</dt><dd>{peer ? history.cursor.toString() : '—'}</dd></div>
      </dl>
      {syncing && <p className="details-note" role="status">正在同步消息…</p>}
    </section>
  </>

  return modal
    ? <dialog ref={dialog} onCancel={close} className="details-panel details-dialog" id="conversation-details" aria-labelledby="details-title">{body}</dialog>
    : <aside className="details-panel" id="conversation-details" aria-labelledby="details-title">{body}</aside>
}

function ChatPane({ readOnly, discard, uid, peer, history, pending, syncing, connected, draft, setDraft, error, send, retry }: {
  uid: string; peer: string; history: History; pending: Pending[]; syncing: boolean; connected: boolean;
  draft: string; setDraft: (value: string) => void; error?: string;
  readOnly: boolean; discard: (entry: Pending) => void;
  send: (message: string) => Promise<void>; retry: (msgId: string) => void;
}) {
  const end = useRef<HTMLDivElement>(null)
  const atBottom = useRef(true)
  const runes = Array.from(draft.trim()).length
  const [saving, setSaving] = useState(false)
  const disabled = readOnly || saving || !connected || runes === 0 || runes > MAX_MESSAGE_RUNES
  const firstMessage = history.messages[0]
  const remoteCount = history.messages.length
  const pendingCount = pending.length
  useEffect(() => {
    if (atBottom.current) end.current?.scrollIntoView({ block: 'end' })
  }, [remoteCount, pendingCount])

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (disabled) return
    setSaving(true)
    void send(draft.trim()).finally(() => setSaving(false))
  }

  return (
    <>
      <div className="timeline" role="log" aria-label="消息记录" aria-live="polite" onScroll={(event) => {
        const { scrollHeight, clientHeight, scrollTop } = event.currentTarget
        atBottom.current = scrollHeight - clientHeight - scrollTop < 80
      }}>
        {error && <p className="timeline-note error" role="alert">{error}</p>}
        {!firstMessage && pending.length === 0 && !error && <div className="empty-conversation">
          <span className="empty-art compact"><MessageCircle size={34} strokeWidth={1.6} aria-hidden /></span>
          <p>{syncing ? '正在同步消息…' : readOnly ? '暂无历史消息' : '向 ' + peer + ' 发送第一条消息'}</p>
        </div>}
        {history.messages.map((message, index) => {
          const previous = history.messages[index - 1]
          const startsDay = message.timestampMs > 0 && (!previous ||
            new Date(previous.timestampMs).toDateString() !== new Date(message.timestampMs).toDateString())
          return <Fragment key={'seq-' + message.seq}>
            {startsDay && <div className="day-label">{dayFormatter.format(message.timestampMs)}</div>}
            <Bubble mine={message.from === uid} from={message.from} content={message.content} time={message.timestampMs} />
          </Fragment>
        })}
        {pending.map((entry) => <Bubble key={entry.msgId} mine from={uid} content={entry.content}
          discard={entry.state === 'rejected' || readOnly ? () => discard(entry) : undefined}
          time={entry.timestampMs} state={entry.state} retry={readOnly ? undefined : () => retry(entry.msgId)} connected={connected} />)}
        <div ref={end} />
      </div>
      {readOnly ? <p className="timeline-note">群聊已解散，仅可查看历史消息。</p> : <form className="composer" onSubmit={submit}>
        <div className="composer-box">
          <textarea aria-label="消息" placeholder={connected ? '输入消息…' : '连接恢复后可发送消息'} value={draft}
            onChange={(event) => setDraft(event.target.value)} onKeyDown={(event) => {
              if (event.key !== 'Enter' || event.shiftKey || event.nativeEvent.isComposing || event.keyCode === 229) return
              event.preventDefault()
              event.currentTarget.form?.requestSubmit()
            }} />
          <div className="composer-bottom">
            <small className={runes > MAX_MESSAGE_RUNES ? 'error' : ''}>
              {runes > MAX_MESSAGE_RUNES ? '消息最多 4096 字符' : 'Enter 发送 · Shift + Enter 换行'}
            </small>
            <button className="primary send-button" type="submit" disabled={disabled}>
              <Send size={15} aria-hidden /> 发送
            </button>
          </div>
        </div>
      </form>}
    </>
  )
}

function Bubble({ discard, mine, from, content, time, state, retry, connected }: {
  mine: boolean; from: string; content: string; time: number; state?: Pending['state'];
  discard?: () => void; retry?: () => void; connected?: boolean;
}) {
  const status = state === 'sending' ? '发送中…' : state === 'unconfirmed' ? '发送待确认'
    : state === 'rejected' ? '发送被拒绝，请检查用户名和消息' : mine ? '已发送' : ''
  return <div className={'message-row' + (mine ? ' mine' : '')}>
    <Avatar uid={from} />
    <div className="message-body">
      <div className="message-meta">
        <strong title={from}>{mine ? '我' : from}</strong>
        {time > 0 && <time>{timeText(time)}</time>}
        {status && <span className={state === 'rejected' ? 'error' : undefined}>{status}</span>}
        {discard && <button className="retry-button" type="button" onClick={discard}>移除记录</button>}
        {retry && state === 'unconfirmed' && <button className="retry-button" type="button" disabled={!connected}
          onClick={retry}>重试</button>}</div>
      <div className="message-content">{content}</div>
    </div>
  </div>
}
