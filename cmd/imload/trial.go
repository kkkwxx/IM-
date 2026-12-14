package main

import (
	"fmt"
	"os"
	"runtime"
	"strings"
	"sync"
	"time"

	"im/api/imv1"
	"im/internal/protocol"
)

var payload = strings.Repeat("im-baseline-", 16) // 192 bytes

type scenario struct {
	kind, group            string
	rate, members, senders int
}

func groupScenarios(id string, members int, list string, senders int) ([]scenario, error) {
	if senders < 1 || senders > members {
		return nil, fmt.Errorf("group senders must be between 1 and %d", members)
	}
	rates, err := parseSteps(list, 1, 1000)
	if err != nil {
		return nil, err
	}
	steps := make([]scenario, len(rates))
	for i, rate := range rates {
		steps[i] = scenario{kind: "group", group: protocol.GroupConversationID(id), rate: rate, members: members, senders: senders}
	}
	return steps, nil
}

type delivery struct {
	seq uint64
	ns  time.Duration
}

type sample struct {
	id, conv, from, to       string
	sender, first, last      int // receiver range [first,last); sender is excluded
	body                     string
	due, started             time.Time
	measured, sent, rejected bool
	skip                     string
	ack                      delivery
	ackFrames                int
	online                   []uint64 // first-copy bitmap relative to first, one bit per device
	onlineSeq                uint64
	lastDelay                time.Duration
	timely                   int
	early                    []int64 // reads racing the write completion
	reached                  int
	timer                    *time.Timer
}

type trial struct {
	mu        sync.Mutex
	samples   map[string]*sample
	pushUS    map[int64]int
	charge    chan struct{}
	closed    bool
	drain     time.Duration
	anomalies int
}

func (m *sample) recipients() int {
	n := m.last - m.first
	if m.sender >= m.first && m.sender < m.last {
		n--
	}
	return n
}

func newTrial(drain time.Duration) *trial {
	return &trial{pushUS: make(map[int64]int), samples: make(map[string]*sample), charge: make(chan struct{}, 256), drain: drain}
}

func (t *trial) finish(s *sample) {
	if s.timer != nil {
		s.timer.Stop()
		s.timer = nil
		<-t.charge
	}
}

func (t *trial) observe(index int, m *imv1.Envelope, at time.Time) {
	if m == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed {
		return
	}
	if m.GetType() == imv1.MsgType_MSG_TYPE_SYSTEM {
		if s := t.samples[m.GetRequestMsgId()]; s != nil && index == s.sender && s.ack.seq == 0 {
			s.rejected = true
			t.finish(s)
		}
		return
	}
	s := t.samples[m.GetMsgId()]
	if s == nil || at.Before(s.started) || at.Sub(s.started) > t.drain {
		return
	}
	if m.GetType() != imv1.MsgType_MSG_TYPE_TEXT || m.GetSeq() == 0 || m.GetContent() != s.body || m.GetFrom() != s.from ||
		(index != s.sender && (index < s.first || index >= s.last)) {
		t.anomalies++
		return
	}
	result := delivery{seq: m.GetSeq(), ns: at.Sub(s.started)}
	if index == s.sender {
		s.ackFrames++
		if s.ack.seq == 0 {
			s.ack = result
			t.finish(s)
		} else if s.ack.seq != result.seq {
			t.anomalies++
		}
		return
	}
	if s.onlineSeq != 0 && s.onlineSeq != result.seq {
		t.anomalies++
		return
	}
	slot := index - s.first
	bit := uint64(1) << (slot % 64)
	if s.online[slot/64]&bit != 0 {
		return
	}
	s.online[slot/64] |= bit
	s.onlineSeq = result.seq
	s.reached++
	s.lastDelay = max(s.lastDelay, result.ns)
	if result.ns < 100*time.Millisecond {
		s.timely++
	}
	if s.measured {
		us := result.ns.Microseconds()
		if s.sent {
			t.pushUS[us]++
		} else {
			s.early = append(s.early, us)
		}
	}
}

// Called under t.mu only after a successful WebSocket write.
func (t *trial) markSent(s *sample) {
	s.sent = true
	for _, us := range s.early {
		t.pushUS[us]++
	}
	s.early = nil
}

func (t *trial) issue(p *pool, s *sample, writes *sync.WaitGroup) {
	t.mu.Lock()
	t.samples[s.id] = s
	t.mu.Unlock()
	d := p.devices[s.sender]
	if s.skip != "" {
		return
	}
	if !d.busy.CompareAndSwap(false, true) {
		s.skip = "writer_busy"
		return
	}
	select {
	case t.charge <- struct{}{}:
	default:
		s.skip = "inflight_limit"
		d.busy.Store(false)
		return
	}
	writes.Go(func() {
		defer d.busy.Store(false)
		t.mu.Lock()
		s.started = time.Now()
		s.timer = time.AfterFunc(t.drain, func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			t.finish(s)
		})
		t.mu.Unlock()
		err := d.write(&imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
			Type: imv1.MsgType_MSG_TYPE_TEXT, MsgId: s.id, Content: s.body, To: s.to, Direct: s.conv != s.to,
		}}}, time.Second)
		t.mu.Lock()
		defer t.mu.Unlock()
		if err != nil {
			s.skip = "write_error"
			t.finish(s)
			return
		}
		t.markSent(s)
	})
}

func (l *lab) runIdle() error {
	steps, err := parseSteps(l.opts.idle, 1, 20000)
	if err != nil {
		return err
	}
	names, err := l.seedUsers(steps[len(steps)-1], "idle")
	if err != nil {
		return err
	}
	p := newPool(l, names, false)
	defer p.close()
	for _, step := range steps {
		fmt.Fprintf(os.Stderr, "idle connections=%d, opening sockets\n", step)
		connectStarted := time.Now()
		connectErr := p.connectUntil(step)
		connectTime := time.Since(connectStarted)
		if connectErr == nil {
			if err := sleepUntil(l.ctx, time.Now().Add(l.opts.warmup)); err != nil {
				return err
			}
		}
		start := time.Now()
		before := readRedis(l.ctx, l.rdb)
		active := p.active.Load()
		if connectErr == nil {
			if err := sleepUntil(l.ctx, start.Add(l.opts.window)); err != nil {
				return err
			}
		}
		result := map[string]any{
			"kind": "idle", "run": l.run, "target": step, "active_start": active, "active_end": p.active.Load(),
			"connect_ms": connectTime.Milliseconds(), "started_utc": start.UTC(), "window_s": time.Since(start).Seconds(),
			"redis": redisDelta(before, readRedis(l.ctx, l.rdb)),
		}
		if err := l.output.Encode(result); err != nil {
			return err
		}
		if connectErr != nil {
			return connectErr
		}
		if p.active.Load() != int64(step) {
			return fmt.Errorf("idle connections fell below target, see JSONL")
		}
	}
	return nil
}

func (s scenario) message(p *pool, id string, index int) *sample {
	m := &sample{id: id, body: payload}
	if s.kind == "group" {
		m.conv, m.to, m.last = s.group, s.group, s.members
		m.online = make([]uint64, (s.members+63)/64)
		// Fill Gateway A first so a small sender-count comparison keeps ingress fixed.
		slot := index % s.senders
		m.sender = 2 * slot
		if m.sender >= s.members {
			m.sender = 2*(slot-(s.members+1)/2) + 1
		}
		m.from = p.devices[m.sender].uid
		return m
	}
	m.sender = 2 * (index % (len(p.devices) / 2))
	m.online = make([]uint64, 1)
	m.first, m.last = m.sender+1, m.sender+2
	m.to = p.devices[m.first].uid
	m.from = p.devices[m.sender].uid
	m.conv = protocol.DirectConversationID(m.from, m.to)
	return m
}

func (l *lab) runTrial(p *pool, s scenario, round int) (bool, error) {
	tr := newTrial(l.opts.drain)
	p.trial.Store(tr)
	defer p.trial.Store(nil)
	prefix := messagePrefix()
	fmt.Fprintf(os.Stderr, "%s rate=%d members=%d round=%d (warmup %s, measure %s)\n",
		s.kind, s.rate, s.members, round, l.opts.warmup, l.opts.window)
	interval := time.Second / time.Duration(s.rate)
	var writes sync.WaitGroup
	defer writes.Wait()
	next := 0
	schedule := func(start time.Time, duration time.Duration, measured bool) error {
		count := int(duration * time.Duration(s.rate) / time.Second)
		for i := range count {
			due := start.Add(time.Duration(i) * time.Second / time.Duration(s.rate))
			if err := sleepUntil(l.ctx, due); err != nil {
				return err
			}
			m := s.message(p, fmt.Sprintf("%s%08x", prefix, next), next)
			next++
			m.due, m.measured = due, measured
			if time.Since(due) > interval {
				m.skip = "scheduler_late"
			}
			tr.issue(p, m, &writes)
		}
		return sleepUntil(l.ctx, start.Add(duration))
	}
	if err := schedule(time.Now().Add(20*time.Millisecond), l.opts.warmup, false); err != nil {
		return true, err
	}
	baseline := readRedis(l.ctx, l.rdb)
	dbStart := l.readMySQL()
	active := p.active.Load()
	measure := time.Now().Add(20 * time.Millisecond)
	if err := schedule(measure, l.opts.window, true); err != nil {
		return true, err
	}
	end := readRedis(l.ctx, l.rdb)
	dbEnd := l.readMySQL()
	activeEnd := p.active.Load()
	writes.Wait()
	if err := sleepUntil(l.ctx, measure.Add(l.opts.window).Add(l.opts.drain)); err != nil {
		return true, err
	}
	tr.mu.Lock()
	tr.closed = true
	tr.mu.Unlock()
	p.trial.Store(nil)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	result := summarize(tr, s, measure, l.opts.window)
	result.Run, result.Round, result.Prefix = l.run, round, prefix
	result.ActiveStart, result.ActiveEnd = active, activeEnd
	result.WarmupSeconds, result.DrainSeconds = l.opts.warmup.Seconds(), l.opts.drain.Seconds()
	result.PayloadBytes = len(payload)
	result.Redis = redisDelta(baseline, end)
	result.MySQL = mysqlDelta(dbStart, dbEnd)
	result.DriverHeapBytes = ms.HeapAlloc
	result.DriverGCs = ms.NumGC
	result.DriverGoroutines = runtime.NumGoroutine()
	var err error
	result.Integrity, err = l.reconcile(p, tr, prefix)
	if emitErr := l.output.Encode(result); emitErr != nil {
		return true, emitErr
	}
	if err != nil {
		return true, err
	}
	return result.mustHalt() || activeEnd != int64(len(p.devices)), nil
}

func (l *lab) checkRoundTrip(p *pool) error {
	t := newTrial(15 * time.Second)
	p.trial.Store(t)
	defer p.trial.Store(nil)
	prefix := messagePrefix()
	msg := (scenario{kind: "direct"}).message(p, prefix+"00000000", 0)
	msg.measured = true
	var writes sync.WaitGroup
	t.issue(p, msg, &writes)
	writes.Wait()
	if !msg.sent {
		return fmt.Errorf("cross-Gateway probe was not sent: %s", msg.skip)
	}
	deadline := time.Now().Add(8 * time.Second)
	initial, err := l.probeDelivery(t, msg, deadline, 2)
	if err != nil {
		return err
	}
	if err := p.devices[msg.sender].write(&imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
		Type: imv1.MsgType_MSG_TYPE_TEXT, MsgId: msg.id, Content: msg.body, To: msg.to, Direct: true,
	}}}, time.Second); err != nil {
		return err
	}
	again, err := l.probeDelivery(t, msg, deadline, 3)
	if err != nil || again != initial {
		return fmt.Errorf("cross-Gateway idempotency probe failed")
	}
	t.mu.Lock()
	t.closed = true
	t.mu.Unlock()
	p.trial.Store(nil)
	state, err := l.reconcile(p, t, prefix)
	if err != nil {
		return err
	}
	if state.Committed != 1 || state.SyncMatched != 1 {
		return fmt.Errorf("cross-Gateway probe did not reconcile to one row and one receiver")
	}
	return l.output.Encode(map[string]any{"kind": "probe", "run": l.run, "seq": initial,
		"active": p.active.Load(), "integrity": state})
}

func (l *lab) probeDelivery(t *trial, msg *sample, deadline time.Time, count int) (uint64, error) {
	for time.Now().Before(deadline) {
		t.mu.Lock()
		ack, frames, peers := msg.ack.seq, msg.ackFrames, msg.reached
		t.mu.Unlock()
		if ack != 0 && frames >= count && peers == 1 {
			return ack, nil
		}
		if err := sleepUntil(l.ctx, time.Now().Add(10*time.Millisecond)); err != nil {
			return 0, err
		}
	}
	return 0, fmt.Errorf("cross-Gateway probe did not return a confirmation and a live push")
}
