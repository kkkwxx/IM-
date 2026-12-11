import { useCallback, useEffect, useRef, useState } from 'react'
import { BookUser, X } from 'lucide-react'
import type { AuthSession, Contact, ContactAction, ContactView, Profile } from './auth.ts'
import { Avatar, UserPicker } from './ProfileUI.tsx'
import { displayName, displayUID } from './profiles.ts'

const tabs = { friends: '联系人', incoming: '收到的申请', outgoing: '发出的申请', search: '添加联系人' } as const
type Tab = keyof typeof tabs
type List = { view: ContactView; contacts: Contact[]; cursor: string; loading: boolean; failed: boolean }
type ListRequest = { controller: AbortController; loading: boolean }
const emptyMessages = { friends: '暂无联系人', incoming: '暂无待处理的申请', outgoing: '暂无等待对方处理的申请' }
const success = { apply: '申请已发送。', accept: '已添加联系人。', reject: '已拒绝申请。', remove: '已移除联系人。' }

function ContactIdentity({ profile }: { profile: Profile }) {
  return <div className="contact-identity">
    <Avatar uid={profile.uid} profile={profile} />
    <span><strong>{displayName(profile.uid, profile)}</strong><small>{displayUID(profile.uid)}</small></span>
  </div>
}

type Props = {
  auth: AuthSession; uid: string; revision: number; pending: number; ready: boolean
  refresh: () => void; close: () => void; openChat: (peer: Profile) => void
}

export function Contacts({ auth, uid, revision, pending, ready, refresh, close, openChat }: Props) {
  const dialog = useRef<HTMLDialogElement>(null)
  const activeList = useRef<ListRequest | null>(null)
  const loadedPages = useRef(0)
  const write = useRef<AbortController | null>(null)
  const [tab, setTab] = useState<Tab>('friends')
  const [list, setList] = useState<List>()
  const [picked, setPicked] = useState<Profile>()
  const [relationship, setRelationship] = useState<Contact>()
  const [lookupFailed, setLookupFailed] = useState(false)
  const [saving, setSaving] = useState(false)
  const [notice, setNotice] = useState<{ text: string; error?: boolean }>()

  useEffect(() => {
    dialog.current?.showModal()
    return () => write.current?.abort()
  }, [])

  const load = useCallback(async (view: ContactView, after: string, request: ListRequest) => {
    const { signal } = request.controller
    if (request.loading || signal.aborted) return
    request.loading = true
    setList(current => ({ view, contacts: current?.view === view ? current.contacts : [], cursor: after,
      loading: true, failed: false }))
    try {
      const depth = after ? 1 : Math.max(1, loadedPages.current)
      const fetched: Contact[] = []
      let cursor = after
      let pages = 0
      do {
        const page = await auth.contactPage(view, cursor, signal)
        if (signal.aborted) return
        fetched.push(...page.contacts)
        cursor = page.next_cursor === cursor ? '' : page.next_cursor ?? ''
        pages++
      } while (cursor && pages < depth)
      loadedPages.current = (after ? loadedPages.current : 0) + pages
      setList(current => {
        const contacts = new Map(after && current?.view === view ? current.contacts.map(c => [c.uid, c]) : [])
        for (const contact of fetched) contacts.set(contact.uid, contact)
        return { view, contacts: [...contacts.values()], cursor, loading: false, failed: false }
      })
    } catch {
      if (!signal.aborted) setList(current => current && { ...current, loading: false, failed: true })
    } finally {
      request.loading = false
    }
  }, [auth])

  useEffect(() => {
    if (tab === 'search') return
    const request = { controller: new AbortController(), loading: false }
    activeList.current = request
    void load(tab, '', request)
    return () => {
      request.controller.abort()
      activeList.current = null
    }
  }, [load, revision, tab])

  useEffect(() => {
    if (tab !== 'search' || !picked || saving) return
    const controller = new AbortController()
    setLookupFailed(false)
    void auth.contact(picked.uid, controller.signal).then(result => {
      if (!controller.signal.aborted) setRelationship(result)
    }).catch(() => {
      if (!controller.signal.aborted) { setRelationship(undefined); setLookupFailed(true) }
    })
    return () => controller.abort()
  }, [auth, picked, revision, saving, tab])

  function switchTab(next: Tab) {
    setNotice(undefined)
    if (next !== tab) {
      activeList.current?.controller.abort()
      loadedPages.current = 0
      setList(undefined)
    }
    setTab(next)
    if (next !== 'search') {
      setPicked(undefined)
      setRelationship(undefined)
    }
  }

  async function change(current: Contact, action: ContactAction) {
    if (write.current) return
    const controller = new AbortController()
    write.current = controller
    setSaving(true)
    setNotice(undefined)
    try {
      const { contact, reconciled } = await auth.changeContact(current, action, controller.signal)
      if (controller.signal.aborted) return
      if (tab === 'search' && contact.state === 'pending' && contact.incoming) {
        switchTab('incoming')
        setNotice({ text: '对方已发来申请，请在收到的申请中处理。' })
      } else {
        if (tab === 'search') setRelationship(contact)
        setNotice({ text: reconciled ? '关系状态已刷新，请查看当前结果。' : success[action] })
      }
    } catch {
      if (!controller.signal.aborted) setNotice({ text: '更新结果暂时无法确认，请查看刷新后的状态。', error: true })
    } finally {
      write.current = null
      if (!controller.signal.aborted) {
        setSaving(false)
        refresh()
      }
    }
  }

  function actions(contact: Contact, disabled = saving) {
    if (contact.state === 'accepted') return <>
      <button className="secondary" type="button" disabled={disabled || !ready} onClick={() => {
        const { uid, nickname, avatar_url } = contact
        openChat({ uid, nickname, avatar_url })
      }}>发消息</button>
      <button className="secondary contact-remove" type="button" disabled={disabled}
        onClick={() => void change(contact, 'remove')}>移除</button>
    </>
    if (contact.state === 'pending') {
      if (!contact.incoming) return <small>等待对方处理</small>
      if (tab === 'search') return <button className="secondary" type="button" disabled={disabled}
        onClick={() => switchTab('incoming')}>查看收到的申请</button>
      return <>
        <button className="primary" type="button" disabled={disabled} onClick={() => void change(contact, 'accept')}>同意</button>
        <button className="secondary" type="button" disabled={disabled} onClick={() => void change(contact, 'reject')}>拒绝</button>
      </>
    }
    return <button className="primary" type="button" disabled={disabled}
      onClick={() => void change(contact, 'apply')}>发送申请</button>
  }

  const page = tab === list?.view ? list : undefined
  const current = relationship?.uid === picked?.uid ? relationship : undefined
  return <dialog className="new-chat contacts-dialog" ref={dialog} aria-labelledby="contacts-title"
    onCancel={event => { if (saving) event.preventDefault(); else close() }}>
    <header><span className="dialog-mark"><BookUser size={21} aria-hidden /></span>
      <h2 id="contacts-title">联系人</h2>
      <button className="icon-button" type="button" disabled={saving} onClick={close} aria-label="关闭"><X size={19} /></button>
    </header>
    <nav className="contact-tabs" aria-label="联系人分类">
      {(Object.keys(tabs) as Tab[]).map(key => <button key={key} className="secondary" type="button"
        aria-pressed={tab === key} disabled={saving} onClick={() => switchTab(key)}>
        {tabs[key]}{key === 'incoming' && pending > 0 ? ` (${pending})` : ''}
      </button>)}
    </nav>
    {notice && <p className={notice.error ? 'error' : undefined} role={notice.error ? 'alert' : 'status'}>{notice.text}</p>}
    {tab === 'search' ? <>
      <UserPicker auth={auth} autoFocus action="选择联系人" unavailable={other => other === uid} disabled={saving}
        choose={profile => {
          if (picked?.uid === profile.uid) return
          setNotice(undefined); setRelationship(undefined); setLookupFailed(false); setPicked(profile)
        }} />
      {picked && <div className="contact-row contact-picked">
        <ContactIdentity profile={current ?? picked} />
        <div className="contact-actions">{current ? actions(current) : lookupFailed ?
          <button className="secondary" type="button" onClick={refresh}>重新查询</button> : <small role="status">正在查询关系…</small>}
        </div>
      </div>}
    </> : <section aria-label={tabs[tab]} aria-busy={!page || page.loading || saving}>
      {page?.contacts.length ? <ul className="contact-list">
        {page.contacts.map(contact => <li className="contact-row" key={contact.uid}>
          <ContactIdentity profile={contact} />
          <div className="contact-actions">{actions(contact, saving || page.loading)}</div>
        </li>)}
      </ul> : null}
      {(!page || page.loading) && <p role="status">正在加载…</p>}
      {page?.failed && <p className="error" role="alert">加载失败，请重试。</p>}
      {page && !page.loading && !page.failed && !page.contacts.length && <p>{emptyMessages[tab]}</p>}
      {page && (page.cursor || page.failed) && <button className="secondary contact-more" type="button"
        disabled={saving || page.loading} onClick={() => {
          if (activeList.current) void load(tab, page.cursor, activeList.current)
        }}>{page.failed ? '重试' : '加载更多'}</button>}
    </section>}
  </dialog>
}
