import { Virtuoso, type VirtuosoHandle } from 'react-virtuoso'
import { useEffect, useMemo, useRef, useState, useSyncExternalStore, type FormEvent } from 'react'
import {
  Pin, BellOff, UsersRound, Activity, BookUser, ChevronLeft, LogOut, MessageCircle, MessageSquarePlus, MessagesSquare,
  PanelRight, RefreshCw, Search, Send, X,
} from 'lucide-react'
import schema from '../../api/proto/im/v1/im.proto?raw'
import { Brand } from './AuthScreen.tsx'
import type { AuthSession, Conversation, Profile } from './auth.ts'
import { ChatSession } from './chat.ts'
import { emptyHistory, type History, type Pending } from './history.ts'
import { createCodec, MAX_MESSAGE_RUNES } from './protocol.ts'
import { GroupDetails, GroupForm, useGroupMembers } from './Groups.tsx'
import { ReminderOptions, Reminders } from './Reminders.tsx'
import { alerts, rank, withLive } from './inbox.ts'
import { Avatar, ProfileDialog, UserPicker } from './ProfileUI.tsx'
import { Contacts } from './Contacts.tsx'
import { displayName, useProfiles, type Profiles } from './profiles.ts'
import './workspace.css'

const title = (c: Conversation, profiles: Profiles) => c.group?.name ?? displayName(c.peer, profiles.get(c.peer))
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

function ConversationAvatar({ conversation, profiles }: { conversation: Conversation; profiles: Profiles }) {
  return <Avatar uid={conversation.group?.name ?? conversation.peer}
    profile={conversation.group ? undefined : profiles.get(conversation.peer)} />
}

function NewChat({ auth, close, select }: { auth: AuthSession; close: () => void; select: (peer: Profile) => void }) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => { dialog.current?.showModal() }, [])

  return (
    <dialog className="new-chat" ref={dialog} onCancel={close} aria-labelledby="new-chat-title">
      <header>
        <span className="dialog-mark"><MessageSquarePlus size={22} aria-hidden /></span>
        <button className="icon-button" type="button" onClick={close} aria-label="关闭"><X size={19} /></button>
      </header>
      <h2 id="new-chat-title">发起私聊</h2>
      <UserPicker auth={auth} autoFocus action="打开会话" choose={profile => { select(profile); close() }} />
    </dialog>
  )
}

export function Workspace({ uid, auth }: { uid: string; auth: AuthSession }) {
  const [reminders] = useState(() => new Reminders())
  const [chat] = useState(() => new ChatSession(uid, auth, codec, reminders.notify))
  const state = useSyncExternalStore(chat.subscribe, chat.snapshot)
  const [newChat, setNewChat] = useState(false)
  const [query, setQuery] = useState('')
  const [details, setDetails] = useState({ desktop: true, compact: false })
  const [createGroup, setCreateGroup] = useState(false)
  const [editProfile, setEditProfile] = useState(false)
  const [contactsOpen, setContactsOpen] = useState(false)
  const [pendingContacts, setPendingContacts] = useState(0)
  const [filter, setFilter] = useState('全部')
  const wide = useSyncExternalStore(subscribeDetailsViewport, () => desktopDetails.matches)
  const detailsMode = wide ? 'desktop' : 'compact'
  const detailsOpen = details[detailsMode] && (wide || !state.removed)
  const setDetailsOpen = (open: boolean) => setDetails((current) => ({ ...current, [detailsMode]: open }))
  useEffect(() => {
    chat.start()
    return () => { chat.stop(); reminders.close() }
  }, [chat, reminders])

  useEffect(() => {
    const controller = new AbortController()
    void auth.pendingContacts(controller.signal).then(({ count }) => {
      if (!controller.signal.aborted) setPendingContacts(count)
    }).catch(() => { /* Recheck on the next invalidation or periodic refresh. */ })
    return () => controller.abort()
  }, [auth, state.contactsRevision])

  useEffect(() => {
    const timer = window.setInterval(() => {
      if (document.visibilityState === 'visible') chat.refreshContacts()
    }, 60_000)
    return () => window.clearInterval(timer)
  }, [chat])

  useEffect(() => {
    if (state.removed) setDetails(current => ({ ...current, compact: false }))
  }, [state.removed])

  const selected = state.selected
  const roster = useGroupMembers(auth, chat, selected?.group?.id, state.membersVersion)
  const selectedID = selected?.id ?? ''
  const history = state.histories[selectedID] ?? emptyHistory
  const neededProfiles = useMemo(() => {
    const needed = new Set<string>(roster.members)
    for (const conversation of state.conversations) {
      if (!conversation.group) needed.add(conversation.peer)
      if (conversation.last?.from) needed.add(conversation.last.from)
    }
    if (selected && !selected.group) needed.add(selected.peer)
    for (const message of history.messages) needed.add(message.from)
    for (const typist of state.typing) needed.add(typist)
    return [...needed]
  }, [history.messages, roster.members, selected, state.conversations, state.typing])
  const { profiles, remember, refresh } = useProfiles(auth, uid, neededProfiles)
  const own = profiles.get(uid)
  const ownName = displayName(uid, own)
  const status = !selected ? '' : state.typing.length
    ? (selected.group ? state.typing.slice(0, 2).map(typist => displayName(typist, profiles.get(typist))).join('、')
      + (state.typing.length > 2 ? ' 等人' : '') : '对方') + '正在输入…'
    : selected.group?.status === 0 && roster.members && state.connection === 'connected'
      ? '群聊 · ' + roster.members.filter(uid => state.online.has(uid)).length + ' 人在线'
      : !selected.group && state.online.has(selected.peer) ? '私聊 · 在线' : kind(selected)
  const pending = state.pending.filter(item => chat.entryID(item) === selectedID)
  const inbox = state.conversations.map(conversation => ({
    ...withLive(conversation, state.histories[conversation.id]?.messages ?? [], uid, state.loaded && !state.listError),
    source: conversation,
    waiting: state.pending.some(entry => chat.entryID(entry) === conversation.id),
  }))
  const total = alerts(inbox)
  useEffect(() => {
    const original = document.title
    document.title = total ? '(' + total + ') ' + original : original
    return () => { document.title = original }
  }, [total])
  const list = inbox.sort(rank)
    .filter(c => (filter === '全部' || !!c.group === (filter === '群聊')) &&
      (title(c, profiles) + ' ' + (c.group?.id ?? c.peer)).toLowerCase().includes(query.trim().toLowerCase()))
  function showAll() { setFilter('全部'); setQuery('') }
  function openDirect(peer: Profile) { remember(peer); showAll(); chat.select(chat.direct(peer.uid)) }

  return (
    <main className={'workspace' + (selected ? ' showing-chat' : '') + (wide && detailsOpen ? ' with-details' : '')}>
      {state.notice && <div className="group-notice" role="status">{state.notice}</div>}
      <div className="workspace-sidebar">
        <nav className="rail" aria-label="工作台">
          <Brand />
          <button className="rail-button rail-current" type="button" aria-label="会话列表" title="会话列表"
            onClick={() => chat.select(null)}><MessageCircle size={19} /></button>
          <button className="rail-button contacts-rail" type="button" aria-label="联系人" title="联系人"
            aria-description={pendingContacts ? pendingContacts + ' 个待处理申请' : undefined}
            aria-haspopup="dialog" onClick={() => { chat.refreshContacts(); setContactsOpen(true) }}>
            <BookUser size={19} />
            {pendingContacts > 0 && <span className="contacts-count" aria-hidden>{Math.min(99, pendingContacts)}{pendingContacts > 99 ? '+' : ''}</span>}
          </button>
          <div className="rail-bottom">
            <button className="rail-button" type="button" aria-label="退出登录" title="退出登录"
              onClick={() => auth.logout()}><LogOut size={18} /></button>
            <button className="rail-account" type="button" aria-label="编辑个人资料" title={'编辑个人资料 · ' + ownName}
              onClick={() => setEditProfile(true)}><Avatar uid={uid} profile={own} /></button>
          </div>
        </nav>
        <aside className="sidebar" aria-label="会话列表">
          <header className="list-heading">
            <div><h1>会话</h1><p title={'@' + uid}>{own?.nickname || '@' + uid}</p></div>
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
              onClick={() => { refresh(true); void chat.refreshConversations() }}><RefreshCw size={15} /></button></div>
          {state.removed && <p className="list-note" role="status">该群已关闭或暂时无法访问。</p>}
          {state.listError && <p className="list-note error" role="alert">会话加载失败，请重试。</p>}
          {!state.loaded && <p className="list-note" role="status">正在加载会话…</p>}
          {state.loaded && !state.listError && list.length === 0 &&
            <p className="list-note">{query ? '没有匹配的会话' : '暂无会话'}</p>}
          <ul className="conversation-list">
            {list.map(c => <li key={c.id}>
              <button className={'conversation' + (c.id === selectedID ? ' selected' : '')}
                aria-current={c.id === selectedID ? 'true' : undefined} type="button" onClick={() => chat.select(c.source)}>
                <span className="inbox-avatar"><ConversationAvatar conversation={c} profiles={profiles} />
                  {!c.group && state.online.has(c.peer) && <i className="online" aria-label="在线" />}
                  {c.unread > 0 && <span className={'count' + (c.muted ? ' silent' : '')}
                    aria-label={c.unread + ' 条未读'}>{c.unread > 99 ? '99+' : c.unread}</span>}
                </span>
                <span className="conversation-copy">
                  <span className="conversation-preview"><strong title={title(c, profiles)}>{c.pinned && <Pin size={13} aria-label="置顶" />} {c.muted && <BellOff size={13} aria-label="免打扰" />} {c.group && <UsersRound size={14} aria-label="群聊" />} {title(c, profiles)}</strong>
                    {c.last?.timestampMs ? <time>{new Date(c.last.timestampMs).toDateString() === new Date().toDateString()
                      ? timeText(c.last.timestampMs) : dayFormatter.format(c.last.timestampMs)}</time> : null}
                  </span>
                    <small>{c.group?.status === 1 ? kind(c) : c.waiting ? '有未完成的发送' : state.drafts[c.id]
                      ? '[草稿] ' + state.drafts[c.id] : c.last
                        ? (c.group ? displayName(c.last.from, profiles.get(c.last.from)) + '：' : '') + c.last.content : kind(c)}</small>
                </span>
              </button>
            </li>)}
          </ul>
        </aside>
      </div>
      <section className="chat-area" aria-label={selected ? title(selected, profiles) + ' · ' + kind(selected) : '聊天'}>
        <header className="chat-header">
          {selected && <button type="button" className="icon-button back-button" aria-label="返回会话列表"
            onClick={() => chat.select(null)}><ChevronLeft size={23} /></button>}
          {selected ? <><div className="header-avatar"><ConversationAvatar conversation={selected} profiles={profiles} /></div>
            <div className="chat-heading"><h2 title={title(selected, profiles)}>{title(selected, profiles)}</h2><p>{status}</p></div></>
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
          {selected ? <ChatPane chat={chat} target={selected} key={selectedID} uid={uid} peer={title(selected, profiles)} profiles={profiles}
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
        reminders={reminders} roster={roster} profiles={profiles} remember={remember}
        selected={selected} auth={auth} chat={chat} history={history} connection={state.connection} syncing={state.syncing.has(selectedID)}
        unconfirmed={(selected ? pending : state.pending).filter((item) => item.state === 'unconfirmed').length}
        close={() => setDetailsOpen(false)} />}
      {newChat && <NewChat auth={auth} close={() => setNewChat(false)}
        select={openDirect} />}
      {contactsOpen && <Contacts auth={auth} uid={uid} revision={state.contactsRevision} pending={pendingContacts} ready={state.ready}
        refresh={chat.refreshContacts} close={() => setContactsOpen(false)}
        openChat={peer => { openDirect(peer); setContactsOpen(false) }} />}
      {createGroup && <GroupForm auth={auth} chat={chat} action={{ kind: 'create' }} remember={remember}
        close={success => { if (success) showAll(); setCreateGroup(false) }} />}
      {editProfile && <ProfileDialog auth={auth} uid={uid} profile={own} close={() => setEditProfile(false)} save={remember} />}
    </main>
  )
}

function ConversationDetails({ modal, selected, chat, auth, history, connection, syncing, unconfirmed, close, reminders, roster, profiles, remember }: {
  reminders: Reminders; roster: ReturnType<typeof useGroupMembers>; profiles: Profiles; remember: (profile: Profile) => void
  modal: boolean; selected: Conversation | null; auth: AuthSession; chat: ChatSession; history: History; connection: keyof typeof connectionLabels;
  syncing: boolean; unconfirmed: number; close: () => void;
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  useEffect(() => {
    if (modal) dialog.current?.showModal()
  }, [modal])

  const { saving, settingError } = useSyncExternalStore(chat.subscribe, chat.snapshot)
  const peer = selected ? title(selected, profiles) : ''
  const body = <>
    <header className="details-heading">
      <h2 id="details-title">会话详情</h2>
      <button className="icon-button" type="button" onClick={close} aria-label="关闭详情" title="关闭详情"><X size={18} /></button>
    </header>
    {selected && <div className="details-profile">
      <ConversationAvatar conversation={selected} profiles={profiles} />
      <strong title={peer}>{peer}</strong>
      <span>{kind(selected)}{!selected.group && peer !== selected.peer && ' · @' + selected.peer}</span>
    </div>}
    {selected && <section className="details-section inbox-options">
      {selected.read === undefined && !selected.group ? <p className="details-note">会话同步到服务器后可置顶或开启免打扰。</p> :
        (['pinned', 'muted'] as const).map(key => <button key={key} role="switch" aria-checked={!!selected[key]}
          disabled={!!saving} onClick={() => void chat.setting(selected.id, { [key]: !selected[key] })}>
          {key === 'pinned' ? <Pin size={15} /> : <BellOff size={15} />}
          {key === 'pinned' ? '置顶会话' : '消息免打扰'}<span aria-hidden />
        </button>)}
      {settingError === selected.id && <p className="error" role="alert">设置未保存，请重试。</p>}
    </section>}
    {selected?.group && <GroupDetails key={selected.id} group={selected.group} chat={chat} auth={auth}
      roster={roster} profiles={profiles} remember={remember} />}
    <ReminderOptions reminders={reminders} />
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

function ChatPane({ chat, target, readOnly, discard, uid, peer, history, pending, syncing, connected, draft, setDraft, error, send, retry, profiles }: {
  uid: string; peer: string; history: History; pending: Pending[]; syncing: boolean; connected: boolean; profiles: Profiles;
  draft: string; setDraft: (value: string) => void; error?: string;
  chat: ChatSession; target: Conversation; readOnly: boolean; discard: (entry: Pending) => void;
  send: (message: string) => Promise<void>; retry: (msgId: string) => void;
}) {
  const lastScroll = useRef(0)
  const list = useRef<VirtuosoHandle>(null)
  const { page } = useSyncExternalStore(chat.subscribe, chat.snapshot)
  const [seen, setSeen] = useState(0n)
  const latest = history.messages.at(-1)?.seq ?? 0n
  const [atBottom, setAtBottom] = useState(true)
  const runes = Array.from(draft.trim()).length
  const [saving, setSaving] = useState(false)
  const disabled = !page.ready || readOnly || saving || !connected || runes === 0 || runes > MAX_MESSAGE_RUNES
  const count = history.messages.length + pending.length
  useEffect(() => {
    if (atBottom) setSeen(latest)
  }, [atBottom, latest])
  useEffect(() => {
    const check = () => {
      if (page.ready && atBottom && document.visibilityState === 'visible') void chat.read(target.id)
    }
    check()
    document.addEventListener('visibilitychange', check)
    return () => document.removeEventListener('visibilitychange', check)
  }, [atBottom, chat, target, history.cursor, page.ready])

  function submit(event: FormEvent<HTMLFormElement>) {
    event.preventDefault()
    if (disabled) return
    setSaving(true)
    void send(draft.trim()).finally(() => setSaving(false))
  }

  return (
    <>
      <div className="timeline" role="log" aria-label="消息记录">
        {error && <p className="timeline-note error" role="alert">{error}</p>}
        {page.failed && <button className="retry-button" onClick={() => void chat.loadPage()}>历史加载失败，点击重试</button>}
        {(!page.ready || !count) && !page.failed && !error && <div className="empty-conversation">
          <span className="empty-art compact"><MessageCircle size={34} strokeWidth={1.6} aria-hidden /></span>
          <p>{!page.ready || syncing ? '正在同步消息…' : readOnly ? '暂无历史消息' : '向 ' + peer + ' 发送第一条消息'}</p>
        </div>}
        {page.ready && count > 0 && <Virtuoso ref={list}
          firstItemIndex={page.first} totalCount={count}
          initialTopMostItemIndex={{ index: 'LAST', align: 'end' }}
          followOutput="auto" atBottomStateChange={setAtBottom} atBottomThreshold={24}
          onScroll={event => {
            const top = event.currentTarget.scrollTop
            if (top < 300 && top < lastScroll.current && page.more && !page.failed) void chat.loadPage()
            lastScroll.current = top
          }}
          computeItemKey={absolute => {
            const i = absolute - page.first
            return history.messages[i]?.seq.toString() ?? pending[i - history.messages.length]?.msgId ?? absolute
          }}
          itemContent={absolute => {
            const i = absolute - page.first
            const message = history.messages[i]
            if (!message) {
              const entry = pending[i - history.messages.length]
              return entry && <div className="timeline-item"><Bubble mine from={uid} profile={profiles.get(uid)} content={entry.content}
                discard={entry.state === 'rejected' || readOnly ? () => discard(entry) : undefined}
                time={entry.timestampMs} state={entry.state} retry={readOnly ? undefined : () => retry(entry.msgId)}
                connected={connected} /></div>
            }
            const previous = history.messages[i - 1]
            const startsDay = message.timestampMs > 0 && (!previous ||
              new Date(previous.timestampMs).toDateString() !== new Date(message.timestampMs).toDateString())
            return <div className="timeline-item" data-seq={String(message.seq)}>
              {startsDay && <div className="day-label">{dayFormatter.format(message.timestampMs)}</div>}
              <Bubble mine={message.from === uid} from={message.from} profile={profiles.get(message.from)}
                content={message.content} time={message.timestampMs} />
            </div>
          }} />}
        {page.ready && page.loading && <span className="older-notice">加载历史消息…</span>}
        {!atBottom && page.ready && <button className="jump-latest"
          onClick={() => list.current?.scrollToIndex({ index: 'LAST', align: 'end' })}>
          ↓ {latest > seen ? '有新消息' : '回到最新'}</button>}
      </div>
      {readOnly ? <p className="timeline-note">群聊已解散，仅可查看历史消息。</p> : <form className="composer" onSubmit={submit}>
        <div className="composer-box">
          <textarea aria-label="消息" placeholder={connected ? '输入消息…' : '连接恢复后可发送消息'} value={draft} onBlur={chat.stopTyping}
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

function Bubble({ discard, mine, from, profile, content, time, state, retry, connected }: {
  mine: boolean; from: string; profile?: Profile; content: string; time: number; state?: Pending['state'];
  discard?: () => void; retry?: () => void; connected?: boolean;
}) {
  const status = state === 'sending' ? '发送中…' : state === 'unconfirmed' ? '发送待确认'
    : state === 'rejected' ? '发送被拒绝，请检查用户名和消息' : mine ? '已发送' : ''
  return <div className={'message-row' + (mine ? ' mine' : '')}>
    <Avatar uid={from} profile={profile} />
    <div className="message-body">
      <div className="message-meta">
        <strong title={from}>{mine ? (profile?.nickname ? profile.nickname + '（我）' : '我') : displayName(from, profile)}</strong>
        {time > 0 && <time>{timeText(time)}</time>}
        {status && <span className={state === 'rejected' ? 'error' : undefined}>{status}</span>}
        {discard && <button className="retry-button" type="button" onClick={discard}>移除记录</button>}
        {retry && state === 'unconfirmed' && <button className="retry-button" type="button" disabled={!connected}
          onClick={retry}>重试</button>}</div>
      <div className="message-content">{content}</div>
    </div>
  </div>
}
