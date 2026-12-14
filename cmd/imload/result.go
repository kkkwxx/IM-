package main

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

type distribution struct {
	N         int         `json:"n"`
	P50MS     float64     `json:"p50_ms"`
	P95MS     float64     `json:"p95_ms"`
	P99MS     float64     `json:"p99_ms"`
	Histogram map[int]int `json:"histogram_ms"`
}

func provideDistribution(values []time.Duration) distribution {
	d := distribution{N: len(values), Histogram: make(map[int]int)}
	if len(values) == 0 {
		return d
	}
	slices.Sort(values)
	pick := func(p int) float64 {
		i := (p*len(values)+99)/100 - 1
		return float64(values[i]) / float64(time.Millisecond)
	}
	d.P50MS, d.P95MS, d.P99MS = pick(50), pick(95), pick(99)
	for _, value := range values {
		d.Histogram[int(value.Milliseconds())]++
	}
	return d
}

// Keep the original nearest-rank rule. Floor to microseconds before counting,
// so the millisecond histogram and the strict 100 ms cutoff stay exact.
func pushDistribution(counts map[int64]int) distribution {
	d := distribution{Histogram: make(map[int]int)}
	keys := make([]int64, 0, len(counts))
	for us, n := range counts {
		d.N += n
		d.Histogram[int(us/1000)] += n
		keys = append(keys, us)
	}
	slices.Sort(keys)
	pick := func(p int) float64 {
		rank := (p*d.N + 99) / 100
		for _, us := range keys {
			rank -= counts[us]
			if rank <= 0 {
				return float64(us) / 1000
			}
		}
		return 0
	}
	d.P50MS, d.P95MS, d.P99MS = pick(50), pick(95), pick(99)
	return d
}

type windowResult struct {
	Planned, Sent, Confirmed      int
	Expected, Reached, Under100MS int
}

type trialResult struct {
	GroupSenders                               int
	Kind, Run, Prefix                          string
	Rate, Members, Round, PayloadBytes         int
	StartedUTC                                 time.Time
	WarmupSeconds, WindowSeconds, DrainSeconds float64
	ActiveStart, ActiveEnd                     int64
	Planned, Sent, Rejected, ConfirmTimeout    int
	Skipped                                    map[string]int
	ExpectedDevices, ReachedDevices            int
	PushTimeout, Anomalies                     int
	SendHz, CoveragePct                        float64
	Confirm, Push, LastPush, Schedule          distribution
	Windows                                    []windowResult
	Redis                                      map[string]redisStat
	MySQL                                      map[string]int64
	DriverHeapBytes                            uint64
	DriverGCs                                  uint32
	DriverGoroutines                           int
	Integrity                                  integrity
}

func summarize(tr *trial, s scenario, start time.Time, window time.Duration) trialResult {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	r := trialResult{Kind: s.kind, Rate: s.rate, Members: s.members, GroupSenders: s.senders, StartedUTC: start.UTC(), WindowSeconds: window.Seconds(),
		Skipped: make(map[string]int), Anomalies: tr.anomalies,
		Windows: make([]windowResult, int((window+30*time.Second-1)/(30*time.Second)))}
	var confirm, tail, schedule []time.Duration
	for _, m := range tr.samples {
		if !m.measured {
			continue
		}
		w := &r.Windows[int(m.due.Sub(start)/(30*time.Second))]
		w.Planned++
		r.Planned++
		if !m.sent {
			r.Skipped[m.skip]++
			continue
		}
		r.Sent++
		w.Sent++
		schedule = append(schedule, m.started.Sub(m.due))
		r.ExpectedDevices += m.recipients()
		w.Expected += m.recipients()
		if m.ack.seq > 0 {
			w.Confirmed++
			confirm = append(confirm, m.ack.ns)
		} else if m.rejected {
			r.Rejected++
		} else {
			r.ConfirmTimeout++
		}
		w.Reached += m.reached
		w.Under100MS += m.timely
		r.ReachedDevices += m.reached
		if m.reached == m.recipients() {
			tail = append(tail, m.lastDelay)
		}
	}
	r.PushTimeout = r.ExpectedDevices - r.ReachedDevices
	r.SendHz = float64(r.Sent) / r.WindowSeconds
	if r.ExpectedDevices > 0 {
		r.CoveragePct = 100 * float64(r.ReachedDevices) / float64(r.ExpectedDevices)
	}
	r.Confirm, r.Push, r.LastPush, r.Schedule = provideDistribution(confirm), pushDistribution(tr.pushUS), provideDistribution(tail), provideDistribution(schedule)
	return r
}

func (r trialResult) mustHalt() bool {
	streak := 0
	for i, w := range r.Windows {
		if float64((i+1)*30) > r.WindowSeconds {
			break
		}
		if w.Planned > 0 && (w.Planned-w.Confirmed)*100 > w.Planned {
			streak++
			if streak == 2 {
				return true
			}
		} else {
			streak = 0
		}
	}
	return r.Sent == 0 || (r.WindowSeconds < 60 && (r.Planned-r.Confirm.N)*100 > r.Planned)
}

func (l *lab) readMySQL() map[string]int64 {
	ctx, cancel := context.WithTimeout(l.ctx, 2*time.Second)
	defer cancel()
	rows, err := l.st.DB().QueryContext(ctx, `SHOW GLOBAL STATUS WHERE Variable_name IN
		('Com_commit','Com_rollback','Innodb_log_waits','Innodb_os_log_written','Innodb_row_lock_waits',
		 'Innodb_row_lock_time','Innodb_buffer_pool_reads','Threads_running','Threads_connected')`)
	if err != nil {
		return nil
	}
	defer rows.Close()
	result := make(map[string]int64)
	for rows.Next() {
		var name, value string
		if rows.Scan(&name, &value) == nil {
			result[name], _ = strconv.ParseInt(value, 10, 64)
		}
	}
	return result
}

func mysqlDelta(before, after map[string]int64) map[string]int64 {
	if len(before) == 0 || len(after) == 0 {
		return nil
	}
	result := make(map[string]int64)
	for key, value := range after {
		if strings.HasPrefix(key, "Threads_") {
			result[key+"_end"] = value
		} else {
			result[key] = value - before[key]
		}
	}
	return result
}

type redisStat struct {
	Calls, Usec int64
}

func readRedis(ctx context.Context, rdb *redis.Client) map[string]redisStat {
	snapshot := make(map[string]redisStat)
	data, err := rdb.Info(ctx, "commandstats").Result()
	if err != nil {
		return snapshot
	}
	for _, line := range strings.Split(data, "\r\n") {
		name, fields, ok := strings.Cut(line, ":")
		if !ok || !strings.HasPrefix(name, "cmdstat_") {
			continue
		}
		var stat redisStat
		for _, field := range strings.Split(fields, ",") {
			key, value, _ := strings.Cut(field, "=")
			switch key {
			case "calls":
				stat.Calls, _ = strconv.ParseInt(value, 10, 64)
			case "usec":
				stat.Usec, _ = strconv.ParseInt(value, 10, 64)
			}
		}
		snapshot[strings.TrimPrefix(name, "cmdstat_")] = stat
	}
	return snapshot
}

func redisDelta(before, after map[string]redisStat) map[string]redisStat {
	delta := make(map[string]redisStat)
	if len(before) == 0 || len(after) == 0 {
		return delta
	}
	for cmd, stat := range after {
		old := before[cmd]
		if stat.Calls > old.Calls {
			delta[cmd] = redisStat{stat.Calls - old.Calls, stat.Usec - old.Usec}
		}
	}
	return delta
}

type integrity struct {
	SenderDrainMS                                                int64
	Committed, DuplicateRows, PayloadMismatch, ConfirmWithoutRow int
	CommitWithoutConfirm, OnlineSequenceMismatch                 int
	SyncExpected, SyncMatched, SyncMissing, SyncErrors           int
	MaxSettlementWaitMS, SyncWallMS                              int64
}

type committed struct {
	ConvID  string `db:"conv_id"`
	ID      string `db:"msg_id"`
	Sender  string `db:"sender"`
	Body    string `db:"content"`
	Seq     uint64 `db:"seq"`
	Settled uint64 `db:"settled"`
}

type syncScope struct {
	device int
	conv   string
}

// Called only after the trial has stopped observing live frames.
func (t *trial) pendingSenders() map[int]string {
	pending := make(map[int]string)
	for _, m := range t.samples {
		if m.measured && m.sent && m.ack.seq == 0 && !m.rejected {
			pending[m.sender] = m.conv
		}
	}
	return pending
}

func (l *lab) reconcile(p *pool, tr *trial, prefix string) (integrity, error) {
	var result integrity
	query := `SELECT m.conv_id,m.seq,m.msg_id,m.sender,m.content,COALESCE(w.settled_seq,0) AS settled
		FROM messages m LEFT JOIN message_sync_watermarks w ON m.conv_id=w.conv_id
		WHERE m.msg_id LIKE ?`
	var rows []committed
	start := time.Now()
	// A sender may have writes queued past the live deadline. Gateway processes
	// SYNC in the same read pump, so wait for a reply before taking the SQL snapshot.
	for sender, conv := range tr.pendingSenders() {
		if _, err := p.devices[sender].sync(l.ctx, conv, 0, time.Minute); err != nil {
			return result, fmt.Errorf("drain sender %d before SQL reconciliation: %w", sender, err)
		}
	}
	result.SenderDrainMS = time.Since(start).Milliseconds()
	start = time.Now()
	ctx, cancel := context.WithTimeout(l.ctx, 30*time.Second)
	defer cancel()
	for {
		rows = nil
		if err := l.st.DB().SelectContext(ctx, &rows, query, prefix+"%"); err != nil {
			return result, fmt.Errorf("query committed rows: %w", err)
		}
		settled := true
		for _, row := range rows {
			if row.Seq > row.Settled {
				settled = false
				break
			}
		}
		if settled {
			break
		}
		if err := sleepUntil(ctx, time.Now().Add(100*time.Millisecond)); err != nil {
			return result, fmt.Errorf("settlement did not reach committed rows: %w", err)
		}
	}
	result.MaxSettlementWaitMS = time.Since(start).Milliseconds()
	byID := make(map[string]committed)
	// A 30 minute group trial can have tens of millions of deliveries. Keep
	// a single immutable ledger per conversation, not 499 copies of each row.
	ledgers := make(map[string]map[string]committed)
	expected := make(map[syncScope]int)
	for _, row := range rows {
		m := tr.samples[row.ID]
		if m == nil || row.ConvID != m.conv {
			result.PayloadMismatch++
			continue
		}
		if !m.measured {
			continue
		}
		if _, exists := byID[row.ID]; exists {
			result.DuplicateRows++
			continue
		}
		byID[row.ID] = row
		result.Committed++
		if row.Sender != p.devices[m.sender].uid || row.Body != m.body || (m.ack.seq > 0 && m.ack.seq != row.Seq) {
			result.PayloadMismatch++
		}
		if m.ack.seq == 0 {
			result.CommitWithoutConfirm++
		}
		if m.onlineSeq != 0 && m.onlineSeq != row.Seq {
			result.OnlineSequenceMismatch += m.reached
		}
		if ledgers[row.ConvID] == nil {
			ledgers[row.ConvID] = make(map[string]committed)
		}
		ledgers[row.ConvID][row.ID] = row
		for d := m.first; d < m.last; d++ {
			if d == m.sender {
				continue
			}
			scope := syncScope{device: d, conv: row.ConvID}
			expected[scope]++
		}
	}
	for id, m := range tr.samples {
		if m.measured && (m.ack.seq > 0 || m.reached > 0) {
			if _, exists := byID[id]; !exists {
				result.ConfirmWithoutRow++
			}
		}
	}
	// Within one device there can be only one outstanding SYNC request.
	byDevice := make([][]syncScope, len(p.devices))
	for scope := range expected {
		byDevice[scope.device] = append(byDevice[scope.device], scope)
	}
	syncStarted := time.Now()
	var mu sync.Mutex
	parallel(len(byDevice), 16, func(i int) {
		for _, scope := range byDevice[i] {
			want := ledgers[scope.conv]
			matched, err := verifySync(l.ctx, p.devices[i], scope.conv, want, expected[scope])
			mu.Lock()
			result.SyncExpected += expected[scope]
			result.SyncMatched += matched
			if err != nil {
				result.SyncErrors++
			}
			mu.Unlock()
		}
	})
	result.SyncWallMS = time.Since(syncStarted).Milliseconds()
	result.SyncMissing = result.SyncExpected - result.SyncMatched
	if result.DuplicateRows+result.PayloadMismatch+result.ConfirmWithoutRow+result.OnlineSequenceMismatch+
		result.SyncMissing+result.SyncErrors+tr.anomalies > 0 {
		return result, fmt.Errorf("message integrity checks failed")
	}
	return result, nil
}

func verifySync(ctx context.Context, d *device, conv string, want map[string]committed, count int) (int, error) {
	since := ^uint64(0)
	for _, row := range want {
		since = min(since, row.Seq-1)
	}
	found := make(map[string]struct{}, count)
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second+time.Duration(len(want)/100)*time.Second)
	defer cancel()
	for len(found) < count {
		page, err := d.sync(ctx, conv, since, 5*time.Second)
		if err != nil {
			return len(found), err
		}
		before := since
		for _, m := range page.GetMessages() {
			if m.Seq <= since {
				return len(found), fmt.Errorf("SYNC cursor did not increase")
			}
			since = m.Seq
			if row, ok := want[m.MsgId]; ok && row.Sender != d.uid && m.Seq == row.Seq && m.From == row.Sender && m.Content == row.Body {
				found[m.MsgId] = struct{}{}
			}
		}
		if !page.HasMore || since == before {
			break
		}
	}
	return len(found), nil
}
