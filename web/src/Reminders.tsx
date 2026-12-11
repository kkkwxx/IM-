import { Bell, Volume2 } from 'lucide-react'
import { useState } from 'react'
import type { Conversation } from './auth.ts'
import type { Message } from './protocol.ts'

// Opt in for this session only. Browser APIs require a user gesture.
export class Reminders {
  audio?: AudioContext
  desktop = false

  notify = (c: Conversation, message: Message) => {
    const audio = this.audio
    if (audio?.state === 'running') {
      const tone = audio.createOscillator()
      const volume = audio.createGain()
      volume.gain.setValueAtTime(0.08, audio.currentTime)
      volume.gain.exponentialRampToValueAtTime(0.001, audio.currentTime + 0.18)
      tone.frequency.value = 740
      tone.connect(volume).connect(audio.destination)
      tone.start()
      tone.stop(audio.currentTime + 0.2)
    }
    if (this.desktop && Notification.permission === 'granted') {
      new Notification(c.group?.name ?? c.peer, { body: message.from + ' 发来一条消息', tag: c.id, silent: true })
    }
  }

  close() {
    void this.audio?.close()
    this.audio = undefined
    this.desktop = false
  }
}

export function ReminderOptions({ reminders }: { reminders: Reminders }) {
  const [sound, setSound] = useState(!!reminders.audio)
  const [desktop, setDesktop] = useState(reminders.desktop)
  const [error, setError] = useState('')
  async function toggleSound() {
    setError('')
    try {
      if (reminders.audio) {
        void reminders.audio.close()
        reminders.audio = undefined
      } else {
        reminders.audio = new AudioContext()
        await reminders.audio.resume()
      }
    } catch {
      reminders.audio = undefined
      setError('浏览器无法播放提示音。')
    }
    setSound(!!reminders.audio)
  }
  async function toggleDesktop() {
    setError('')
    try {
      if (!desktop && await Notification.requestPermission() !== 'granted') throw Error()
      reminders.desktop = !desktop
      setDesktop(!desktop)
    } catch { setError('桌面通知不可用，请检查浏览器权限。') }
  }
  return <section className="details-section inbox-options">
    <h3>本次登录提醒</h3>
    <button role="switch" aria-checked={sound} onClick={toggleSound}><Volume2 size={15} />消息提示音<span aria-hidden /></button>
    <button role="switch" aria-checked={desktop} onClick={toggleDesktop}><Bell size={15} />桌面通知<span aria-hidden /></button>
    {error && <p className="details-note" role="alert">{error}</p>}
  </section>
}
