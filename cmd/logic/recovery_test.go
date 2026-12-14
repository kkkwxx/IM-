package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"

	"im/api/imv1"
	"im/internal/pubsub"
	"im/internal/seq"
	"im/internal/store"
)

func TestDualGatewayRecovery(t *testing.T) {
	dsn := os.Getenv("IM_RECOVERY_MYSQL_DSN")
	redisAddr := os.Getenv("IM_RECOVERY_REDIS_ADDR")
	if dsn == "" && redisAddr == "" {
		t.Skip("run scripts/recovery.ps1 with disposable MySQL and Redis")
	}
	if dsn == "" || redisAddr == "" {
		t.Fatal("both recovery database addresses are required")
	}
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	var st *store.Store
	recoveryEventually(t, 60*time.Second, "disposable MySQL and Redis", func() bool {
		if rdb.Ping(ctx).Err() != nil {
			return false
		}
		var err error
		st, err = store.Open(ctx, dsn)
		return err == nil
	})
	defer st.Close()
	mustRecover(t, st.CheckConversationSchema(t.Context()))

	t.Run("commit_before_publish", func(t *testing.T) {
		lab := newRecoveryLab(t, st, rdb)
		crashing := lab.startLogic("crash")
		a := lab.startGateway("a")
		b := lab.startGateway("b")
		send := lab.connect(a, lab.sender)
		left := lab.connect(a, lab.receiver)
		right := lab.connect(b, lab.receiver)

		start := send.send(lab.receiver, recoveryCrashID, "committed before Logic exit")
		select {
		case <-crashing.done:
			var exit *exec.ExitError
			if !errors.As(crashing.err, &exit) || exit.ExitCode() != recoveryExit {
				t.Fatalf("Logic exit = %v, want injected exit %d", crashing.err, recoveryExit)
			}
		case <-time.After(recoveryWait):
			t.Fatal("Logic did not exit after commit")
		}
		unknown := send.next("uncertain send result", func(f *imv1.Frame) bool {
			return f.GetMessage().GetRequestMsgId() == recoveryCrashID
		})
		if !unknown.frame.GetMessage().GetRetryable() {
			t.Fatal("missing commit response should be retryable")
		}
		want := []recoveryMessage{{1, recoveryCrashID, lab.sender, "committed before Logic exit"}}
		lab.assertRows(want)
		lab.startLogic("logic")
		recoveryStart := time.Now()
		left.catchUp(lab.conv, want)
		right.catchUp(lab.conv, want)
		if len(left.live) != 0 || len(right.live) != 0 {
			t.Fatal("the lost notification unexpectedly arrived as live push")
		}
		catchUp := time.Since(recoveryStart)

		retry := send.send(lab.receiver, recoveryCrashID, want[0].content)
		receipt := send.message(recoveryCrashID)
		assertRecoveryFrame(t, receipt, want[0])
		lab.assertLedger(want)
		t.Logf("send-to-unknown=%s retry-to-confirm=%s two-device SYNC=%s live=0 missing=0 duplicates=0",
			unknown.at.Sub(start), receipt.at.Sub(retry), catchUp)
	})

	t.Run("sequence_gap", func(t *testing.T) {
		for _, abort := range []bool{false, true} {
			name := "late_commit"
			if abort {
				name = "aborted_slot"
			}
			t.Run(name, func(t *testing.T) {
				lab := newRecoveryLab(t, st, rdb)
				lab.runGap(abort)
			})
		}
	})

	t.Run("gateway_kill", func(t *testing.T) {
		lab := newRecoveryLab(t, st, rdb)
		lab.runGatewayCrash(lab.receiver, true)
	})
	t.Run("group_gateway_kill", func(t *testing.T) {
		lab := newRecoveryLab(t, st, rdb)
		gid := strings.ToLower(lab.run)
		mustRecover(t, st.CreateGroup(lab.ctx, gid, "recovery", lab.sender, []string{lab.receiver}))
		lab.conv = "g:" + gid
		lab.runGatewayCrash(lab.conv, false)
	})
	t.Run("group_overload_and_logic_kill", func(t *testing.T) {
		newRecoveryLab(t, st, rdb).runGroupOverload()
	})
	t.Run("group_member_removed", func(t *testing.T) {
		newRecoveryLab(t, st, rdb).runMemberRemoval()
	})
}

func (l *recoveryLab) runGap(abort bool) {
	l.startLogic("manual-settlement")
	send := l.connect(l.startGateway("a"), l.sender)
	read := l.connect(l.startGateway("b"), l.receiver)

	// Reserve N without returning it to the WS sender. The next real WS send
	// therefore commits N+1 before the test releases or abandons N.
	reserved, err := seq.NewAllocator(l.redis, l.st).Alloc(l.ctx, l.conv)
	mustRecover(l.t, err)
	if reserved != 1 {
		l.t.Fatalf("reserved seq = %d, want 1", reserved)
	}
	lower := recoveryMessage{1, "lower", l.sender, "reserved lower sequence"}
	higher := recoveryMessage{2, "higher", l.sender, "higher sequence committed first"}
	send.send(l.receiver, higher.id, higher.content)
	assertRecoveryFrame(l.t, send.message(higher.id), higher)
	assertRecoveryFrame(l.t, read.message(higher.id), higher)
	l.assertRows([]recoveryMessage{higher})
	mustRecover(l.t, l.settle())
	page := read.sync(l.conv)
	if page == nil {
		l.t.Fatal("SYNC failed before gap settlement")
	}
	if read.cursor != 0 || len(read.synced) != 0 || page.GetHasMore() {
		l.t.Fatalf("SYNC crossed the undecided slot: cursor=%d messages=%+v", read.cursor, read.synced)
	}

	pending := &store.Message{ConvID: l.conv, Seq: reserved, MsgID: lower.id, Sender: lower.sender,
		Content: lower.content, CreatedAt: time.Now().UTC()}
	before := time.Now()
	if !abort {
		mustRecover(l.t, l.st.InsertMessage(l.ctx, pending))
		mustRecover(l.t, l.settle())
		want := []recoveryMessage{lower, higher}
		read.catchUp(l.conv, want)
		l.assertLedger(want)
		l.t.Logf("held cursor=0, late commit and SYNC=%s, ordered seqs=[1 2] missing=0", time.Since(before))
		return
	}

	recoveryEventually(l.t, recoveryWait, "gap to become eligible for settlement", func() bool {
		mustRecover(l.t, l.settle())
		return l.settledSeq() == 2
	})
	var aborted bool
	mustRecover(l.t, l.st.DB().GetContext(l.ctx, &aborted,
		"SELECT aborted FROM message_seq_slots WHERE conv_id = ? AND seq = ?", l.conv, reserved))
	if !aborted {
		l.t.Fatal("settled gap must be marked aborted")
	}
	if err := l.st.InsertMessage(l.ctx, pending); !errors.Is(err, store.ErrSeqAborted) {
		l.t.Fatalf("late write returned %v, want ErrSeqAborted", err)
	}
	read.catchUp(l.conv, []recoveryMessage{higher})
	closedGap := time.Since(before)
	lower.seq = 3
	send.send(l.receiver, lower.id, lower.content)
	assertRecoveryFrame(l.t, send.message(lower.id), lower)
	mustRecover(l.t, l.settle())
	want := []recoveryMessage{higher, lower}
	read.catchUp(l.conv, want)
	l.assertLedger(want)
	l.t.Logf("held cursor=0, abort and SYNC=%s, old slot rejected, same ID accepted at seq=3, missing=0", closedGap)
}

func (l *recoveryLab) runGatewayCrash(to string, direct bool) {
	l.startLogic("logic")
	a := l.startGateway("a")
	b := l.startGateway("b")
	send := l.connect(a, l.sender)
	healthy := l.connect(a, l.receiver)
	failed := l.connect(b, l.receiver)
	base := recoveryMessage{1, "base", l.sender, "both devices connected"}
	send.sendText(to, base.id, base.content, direct)
	assertRecoveryFrame(l.t, send.message(base.id), base)
	assertRecoveryFrame(l.t, healthy.message(base.id), base)
	assertRecoveryFrame(l.t, failed.message(base.id), base)
	failed.catchUp(l.conv, []recoveryMessage{base})

	faultStart := time.Now()
	mustRecover(l.t, b.proc.cmd.Process.Kill())
	select {
	case <-b.proc.done:
		if b.proc.err == nil {
			l.t.Fatal("Gateway exited normally after forced termination")
		}
	case <-time.After(recoveryWait):
		l.t.Fatal("killed Gateway did not exit")
	}
	select {
	case <-failed.done:
	case <-time.After(recoveryWait):
		l.t.Fatal("WebSocket on killed Gateway did not close")
	}
	recoveryEventually(l.t, recoveryWait, "dead Gateway to lose its Redis subscription", func() bool {
		channel := pubsub.Channel(b.id)
		count, err := l.redis.PubSubNumSub(l.ctx, channel).Result()
		return err == nil && count[channel] == 0
	})

	during := recoveryMessage{2, "during", l.sender, "healthy device stays online"}
	start := send.sendText(to, during.id, during.content, direct)
	receipt := send.message(during.id)
	assertRecoveryFrame(l.t, receipt, during)
	healthyPush := healthy.message(during.id)
	assertRecoveryFrame(l.t, healthyPush, during)

	reconnected := l.connect(l.startGateway("replacement"), l.receiver)
	connectedAt := time.Since(faultStart)
	reconnected.cursor, reconnected.synced = failed.cursor, slices.Clone(failed.synced)
	want := []recoveryMessage{base, during}
	reconnected.catchUp(l.conv, want)
	recoveredAt := time.Since(faultStart)
	if _, ok := reconnected.live[during.id]; ok {
		l.t.Fatal("outage message should have arrived by SYNC, not live")
	}

	after := recoveryMessage{3, "after", l.sender, "live delivery after reconnect"}
	send.sendText(to, after.id, after.content, direct)
	assertRecoveryFrame(l.t, send.message(after.id), after)
	assertRecoveryFrame(l.t, healthy.message(after.id), after)
	assertRecoveryFrame(l.t, reconnected.message(after.id), after)
	want = append(want, after)
	healthy.catchUp(l.conv, want)
	reconnected.catchUp(l.conv, want)
	l.assertLedger(want)
	l.t.Logf("send-to-confirm=%s healthy-device live=%s kill-to-reconnect=%s kill-to-SYNC=%s missed-live=1 missing=0 duplicates=0",
		receipt.at.Sub(start), healthyPush.at.Sub(start), connectedAt, recoveredAt)
}

func (l *recoveryLab) runMemberRemoval() {
	l.startLogic("logic")
	a, b := l.startGateway("a"), l.startGateway("b")
	gid, former := strings.ToLower(l.run), "former_"+l.run
	l.conv = "g:" + gid
	mustRecover(l.t, l.st.CreateUser(l.ctx, former, "fixture"))
	mustRecover(l.t, l.st.CreateGroup(l.ctx, gid, "recovery", l.sender, []string{l.receiver, former}))
	sender, member, removed := l.connect(a, l.sender), l.connect(b, l.receiver), l.connect(b, former)
	base := recoveryMessage{1, "base", l.sender, "before removal"}
	sender.sendText(l.conv, base.id, base.content, false)
	assertRecoveryFrame(l.t, member.message(base.id), base)
	assertRecoveryFrame(l.t, removed.message(base.id), base)
	mustRecover(l.t, l.st.RemoveGroupMember(l.ctx, gid, l.sender, former))
	after := recoveryMessage{2, "after", l.sender, "members only"}
	sender.sendText(l.conv, after.id, after.content, false)
	assertRecoveryFrame(l.t, member.message(after.id), after)

	// 同一发送连接串行处理，单聊标记经同一 Gateway 频道到达，作为群推送的观察边界。
	sender.send(former, "marker", "still connected")
	assertRecoveryFrame(l.t, removed.message("marker"), recoveryMessage{1, "marker", l.sender, "still connected"})
	if _, ok := removed.live[after.id]; ok {
		l.t.Fatal("former member received a new group push")
	}
	removed.write(&imv1.Frame{Payload: &imv1.Frame_SyncReq{SyncReq: &imv1.SyncRequest{ConvId: l.conv}}})
	reply := removed.next("denied SYNC", func(f *imv1.Frame) bool {
		return f.GetSyncResp() != nil || f.GetMessage().GetRequestConvId() == l.conv
	})
	if msg := reply.frame.GetMessage(); msg == nil || msg.GetRetryable() || msg.GetType() != imv1.MsgType_MSG_TYPE_SYSTEM {
		l.t.Fatal("former member was not denied SYNC")
	}
	want := []recoveryMessage{base, after}
	member.catchUp(l.conv, want)
	l.assertLedger(want)
}

type recoveryMessage struct {
	seq                 uint64
	id, sender, content string
}

func snapshot(m *imv1.Envelope) recoveryMessage {
	return recoveryMessage{m.GetSeq(), m.GetMsgId(), m.GetFrom(), m.GetContent()}
}

func assertRecoveryFrame(t *testing.T, observed observedRecoveryFrame, want recoveryMessage) {
	t.Helper()
	if got := snapshot(observed.frame.GetMessage()); got != want {
		t.Fatalf("message = %+v, want %+v", got, want)
	}
}

func (l *recoveryLab) settle() error {
	_, err := l.st.SettleSequences(l.ctx, sequenceGapGrace)
	return err
}

func (l *recoveryLab) assertRows(want []recoveryMessage) {
	l.t.Helper()
	rows, err := l.st.ListMessages(l.ctx, l.conv, 0, len(want)+1)
	mustRecover(l.t, err)
	got := make([]recoveryMessage, 0, len(rows))
	for _, row := range rows {
		got = append(got, recoveryMessage{uint64(row.Seq), row.MsgID, row.Sender, row.Content})
	}
	if !slices.Equal(got, want) {
		l.t.Fatalf("MySQL timeline = %+v, want %+v", got, want)
	}
}

func (l *recoveryLab) settledSeq() int64 {
	l.t.Helper()
	var settled int64
	mustRecover(l.t, l.st.DB().GetContext(l.ctx, &settled,
		"SELECT COALESCE(MAX(settled_seq), 0) FROM message_sync_watermarks WHERE conv_id = ?", l.conv))
	return settled
}

func (l *recoveryLab) assertLedger(want []recoveryMessage) {
	l.t.Helper()
	l.assertRows(want)
	allocated, err := l.redis.Get(l.ctx, "seq:"+l.conv).Int64()
	mustRecover(l.t, err)
	settled := l.settledSeq()
	finalSeq := int64(want[len(want)-1].seq)
	if settled != finalSeq || allocated != finalSeq {
		l.t.Fatalf("terminal Redis allocated=%d MySQL settled=%d want=%d", allocated, settled, finalSeq)
	}
	l.t.Logf("MySQL rows=%d settled=%d Redis allocated=%d; device timelines match", len(want), settled, allocated)
}

func (l *recoveryLab) runGroupOverload() {
	gid := strings.ToLower(l.run)
	l.conv = "g:" + gid
	mustRecover(l.t, l.st.CreateGroup(l.ctx, gid, "recovery", l.sender, []string{l.receiver}))
	proc := l.startLogic("blocked-group-push")
	send := l.connect(l.startGateway("a"), l.sender)
	read := l.connect(l.startGateway("b"), l.receiver)
	// 挂起所有群通知，直到占满 Logic 名额。客户端收到的只能是提交回执。
	var want []recoveryMessage
	var retry recoveryMessage
	for seq := 1; seq <= 50; seq++ {
		m := recoveryMessage{uint64(seq), fmt.Sprintf("load%02d", seq), l.sender, "held push"}
		send.sendText(l.conv, m.id, m.content, false)
		resp := send.next(m.id, func(f *imv1.Frame) bool {
			msg := f.GetMessage()
			return msg.GetMsgId() == m.id || msg.GetRequestMsgId() == m.id
		})
		if msg := resp.frame.GetMessage(); msg.GetType() == imv1.MsgType_MSG_TYPE_SYSTEM {
			if !msg.Retryable || msg.RequestMsgId != m.id {
				l.t.Fatal("non-retryable backpressure")
			}
			retry = m
			break
		}
		assertRecoveryFrame(l.t, resp, m)
		want = append(want, m)
	}
	if retry.id == "" || len(want) == 0 {
		l.t.Fatal("group overload did not reach a bounded limit")
	}
	l.assertRows(want)
	send.send(l.receiver, "direct", "unrelated")
	assertRecoveryFrame(l.t, read.message("direct"), recoveryMessage{1, "direct", l.sender, "unrelated"})
	delete(read.live, "direct")
	start := time.Now()
	mustRecover(l.t, proc.cmd.Process.Kill())
	select {
	case <-proc.done:
	case <-time.After(recoveryWait):
		l.t.Fatal("Logic did not exit")
	}
	l.startLogic("logic")
	read.catchUp(l.conv, want)
	duration := time.Since(start)
	if len(read.live) != 0 {
		l.t.Fatal("blocked group notification arrived live")
	}
	l.assertLedger(want)
	send.sendText(l.conv, retry.id, retry.content, false)
	assertRecoveryFrame(l.t, send.message(retry.id), retry)
	assertRecoveryFrame(l.t, read.message(retry.id), retry)
	want = append(want, retry)
	read.catchUp(l.conv, want)
	l.assertLedger(want)
	l.t.Logf("acked before publish=%d retryable rejection=1 direct=ok Logic kill-to-SYNC=%s same-ID retry seq=%d missing=0 duplicates=0", len(want)-1, duration, retry.seq)
}
