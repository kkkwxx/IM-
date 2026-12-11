import { useEffect, useRef, useState, type FormEvent } from 'react'
import { UsersRound, X, Pencil, UserPlus, UserMinus } from 'lucide-react'
import { type AuthSession, type Group, type Profile, HttpError } from './auth.ts'
import type { ChatSession } from './chat.ts'
import { byteLength, USERNAME_BYTES } from './protocol.ts'
import { Avatar, UserPicker } from './ProfileUI.tsx'
import { displayName, displayUID, type Profiles } from './profiles.ts'

const titles = { create: '创建群聊', rename: '修改群名', invite: '邀请成员', kick: '移出群聊', leave: '退出群聊', disband: '解散群聊' }
type Action = { kind: keyof typeof titles; member?: string }
type Props = { auth: AuthSession; chat: ChatSession; remember: (profile: Profile) => void }
const reasons: Record<string, string> = {
  invalid_name: '群名须为 1 至 64 个字符。', user_not_found: '有用户名不存在，请核对后重试。',
  group_full: '群成员最多 500 人。', group_dissolved: '此群已解散。', not_group_owner: '仅群主可以执行此操作。',
  group_not_found: '你已无法访问此群。', not_group_member: '该用户已不在群中。',
}

export function GroupForm({ auth, chat, action, group, close, remember, existingMembers }: Props & {
  action: Action; group?: Group; close: (success: boolean) => void; existingMembers?: string[]
}) {
  const dialog = useRef<HTMLDialogElement>(null)
  const [name, setName] = useState(group?.name ?? '')
  const [members, setMembers] = useState('')
  const [picked, setPicked] = useState<Profile[]>([])
  const [error, setError] = useState('')
  const [busy, setBusy] = useState(false)
  const [lifetime] = useState(() => new AbortController())
  useEffect(() => {
    dialog.current?.showModal()
    return () => lifetime.abort()
  }, [lifetime])
  const { kind, member } = action
  const named = kind === 'create' || kind === 'rename'
  const inviting = kind === 'create' || kind === 'invite'
  const destructive = !named && !inviting
  const manual = members.split(/\r?\n/).filter(Boolean)
  const uids = [...new Set([...picked.map(profile => profile.uid), ...manual])]
  const unavailable = new Set([auth.getUID(), ...(existingMembers ?? []), ...uids])

  async function submit(event: FormEvent) {
    event.preventDefault()
    if (busy) return
    const label = name.trim()
    if (named && (!label || Array.from(label).length > 64)) return setError(reasons.invalid_name)
    if (inviting && ((kind === 'invite' && !uids.length) || uids.some(uid => byteLength(uid) > USERNAME_BYTES))) {
      return setError('请选择成员或填写有效用户名，每行一个。')
    }
    setBusy(true)
    const path = '/' + group?.id
    const signal = lifetime.signal
    try {
      switch (kind) {
        case 'create': {
          const created = await auth.groupRequest<Group>('', signal, 'POST', { name: label, members: uids })
          chat.applyGroup(created, true)
          break
        }
        case 'rename':
          await auth.groupRequest(path, signal, 'PATCH', { name: label })
          chat.applyGroup({ ...group!, name: label })
          break
        case 'invite': {
          const result = await auth.groupRequest<{ added: number }>(path + '/members', signal, 'POST', { uids })
          if (!result.added) return setError('这些用户已经在群里。')
          break
        }
        case 'kick':
          // URL parsers normalize standalone dot segments before sending.
          if (member === '.' || member === '..') return setError('当前接口无法在网页端移除此用户名。')
          await auth.groupRequest(path + '/members/' + encodeURIComponent(member!), signal, 'DELETE')
          break
        case 'leave':
          await auth.groupRequest(path + '/leave', signal, 'POST')
          chat.removeGroup('g:' + group!.id)
          break
        case 'disband':
          await auth.groupRequest(path + '/disband', signal, 'POST')
          chat.applyGroup({ ...group!, status: 1 })
          break
      }
      close(true)
    } catch (err) {
      setError((err instanceof HttpError && reasons[err.message]) || '操作未确认，请刷新群信息后再试。')
      if (!signal.aborted) void chat.refreshConversations()
    } finally {
      setBusy(false)
    }
  }

  return <dialog ref={dialog} className="new-chat group-form" aria-labelledby="group-title"
    onCancel={event => { event.stopPropagation(); if (busy) event.preventDefault(); else close(false) }}>
    <form onSubmit={submit}>
      <header><span className="dialog-mark"><UsersRound size={21} /></span>
        <button className="icon-button" type="button" disabled={busy} aria-label="关闭" onClick={() => close(false)}><X size={18} /></button>
      </header>
      <h2 id="group-title">{titles[kind]}</h2>
      {destructive && <p>{kind === 'kick' ? '移出「' + member + '」后，对方将无法查看此群历史。'
        : kind === 'leave' ? '退出「' + group?.name + '」后，将无法查看历史。本机群草稿与待确认记录也会清除。'
        : '解散「' + group?.name + '」后无法恢复。现有成员仍可查看历史，但不能继续发消息。'}</p>}
      {named && <><label htmlFor="group-name">群名</label>
        <input id="group-name" autoFocus required placeholder="输入群名" value={name} onChange={e => setName(e.target.value)} /></>}
      {inviting && <><UserPicker auth={auth} autoFocus={kind === 'invite'} disabled={busy} action="选择成员"
        unavailable={uid => unavailable.has(uid)} choose={profile => {
          remember(profile)
          setPicked(current => current.some(member => member.uid === profile.uid) ? current : [...current, profile])
          setError('')
        }} />
        {picked.length > 0 && <ul className="picked-users" aria-label="已选成员">{picked.map(profile => {
          const display = displayName(profile.uid, profile)
          const uidLabel = displayUID(profile.uid)
          return <li key={profile.uid}><span>{display} <small>{uidLabel}</small></span>
            <button className="icon-button" type="button" disabled={busy} aria-label={'取消选择 ' + display + '（' + uidLabel + '）'}
              onClick={() => setPicked(current => current.filter(member => member.uid !== profile.uid))}><X size={14} /></button>
          </li>
        })}</ul>}
        <label htmlFor="members">手动填写成员用户名（选填）</label>
        <textarea id="members" rows={4} placeholder="每行一个用户名" value={members} onChange={e => setMembers(e.target.value)} />
        <small>新成员可以查看加入前的聊天记录。</small></>}
      {error && <p role="alert" className="error">{error}</p>}
      <footer><button className="secondary" type="button" disabled={busy} onClick={() => close(false)}>取消</button>
        <button className={'primary' + (destructive ? ' destructive' : '')} disabled={busy}>
          {busy ? '提交中…' : (destructive ? '确认' : '') + titles[kind]}
        </button></footer>
    </form>
  </dialog>
}

export function useGroupMembers(auth: AuthSession, chat: ChatSession, id: string | undefined, revision: number) {
  const [result, setResult] = useState<{ id: string; members: string[] }>()
  const [failed, setFailed] = useState(false)
  const [version, reload] = useState(0)
  useEffect(() => {
    if (!id) { setResult(undefined); return }
    setFailed(false)
    const controller = new AbortController()
    let timer: number
    async function load() {
      try {
        const result = await auth.groupRequest<{ members: string[] }>('/' + id + '/members', controller.signal)
        if (controller.signal.aborted) return
        setResult({ id: id!, members: result.members })
        setFailed(false)
      } catch (error) {
        if (controller.signal.aborted) return
        if (error instanceof HttpError && error.message === 'group_not_found') chat.removeGroup('g:' + id)
        setFailed(true)
      }
      timer = window.setTimeout(load, 60_000)
    }
    void load()
    return () => { controller.abort(); clearTimeout(timer) }
  }, [id, auth, chat, version, revision])
  return { members: result?.id === id ? result?.members : undefined, failed, reload: () => reload(v => v + 1) }
}

export function GroupDetails({ group, auth, chat, roster, remember, profiles }: Props & {
  group: Group; roster: ReturnType<typeof useGroupMembers>; profiles: Profiles
}) {
  const { members, failed, reload } = roster
  const [action, setAction] = useState<Action>()
  const owner = group.owner_uid === auth.getUID()
  const active = group.status === 0

  return <section className="details-section">
    <h3><UsersRound size={16} />群成员 {members?.length}</h3>
    {active && owner && <div className="group-actions">
      <button onClick={() => setAction({ kind: 'invite' })}><UserPlus size={14} />邀请成员</button>
      <button onClick={() => setAction({ kind: 'rename' })}><Pencil size={14} />修改群名</button>
    </div>}
    {failed ? <button className="retry-button" onClick={reload}>成员加载失败，重试</button>
      : !members ? <p className="details-note">正在加载成员…</p> : null}
    <ul className="members">{members?.map(member => {
      const profile = profiles.get(member)
      const name = displayName(member, profile)
      const label = name === member ? name : name + '（@' + member + '）'
      return <li key={member}>
        <span className="member-profile" title={label}><Avatar uid={member} profile={profile} />
          <span>{active && chat.snapshot().online.has(member) && <i className="online" aria-label="在线" />}{name}</span>
        </span>
        {member === group.owner_uid ? <small>群主</small> : active && owner &&
          <button className="icon-button" title={'移出 ' + label} aria-label={'移出 ' + label}
            onClick={() => setAction({ kind: 'kick', member })}><UserMinus size={15} /></button>}
      </li>
    })}</ul>
    <p className="details-note">群 ID · {group.id}</p>
    {active && <button className="group-exit" onClick={() => setAction({ kind: owner ? 'disband' : 'leave' })}>
      {owner ? titles.disband : titles.leave}
    </button>}
    {active && action && <GroupForm auth={auth} chat={chat} group={group} action={action} remember={remember}
      existingMembers={members}
      close={success => { setAction(undefined); if (success) reload() }} />}
  </section>
}
