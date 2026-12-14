package main

import (
	"testing"
	"time"

	"im/api/imv1"
)

func TestGroupRateSteps(t *testing.T) {
	steps, err := groupScenarios("Room", 500, "5,15,25", 1)
	if err != nil || len(steps) != 3 {
		t.Fatalf("steps=%v err=%v", steps, err)
	}
	for i, rate := range []int{5, 15, 25} {
		if s := steps[i]; s.rate != rate || s.group != "g:room" || s.members != 500 || s.kind != "group" {
			t.Fatalf("unexpected scenario: %+v", s)
		}
	}
	for _, input := range []string{"0", "1,1", "5,2", "10,"} {
		if _, err := groupScenarios("room", 500, input, 1); err == nil {
			t.Fatalf("accepted %q", input)
		}
	}
	if _, err := groupScenarios("room", 2, "10", 3); err == nil {
		t.Fatal("accepted too many senders")
	}
}

func TestGroupSendersExcludeOnlyCurrentSender(t *testing.T) {
	p := newPool(nil, []string{"a", "b", "c", "d", "e"}, true)
	steps, err := groupScenarios("room", 5, "5", 5)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	tr := newTrial(time.Second)
	for i, sender := range []int{0, 2, 4, 1, 3, 0} {
		id := string(rune('a' + i))
		m := steps[0].message(p, id, i)
		if m.sender != sender || m.recipients() != 4 {
			t.Fatalf("sample %d: %+v", i, m)
		}
		m.due, m.started, m.sent, m.measured = start, start, true, true
		tr.samples[id] = m
		for d := range p.devices {
			msg := &imv1.Envelope{Type: imv1.MsgType_MSG_TYPE_TEXT, MsgId: id, Seq: uint64(i + 1), From: p.devices[sender].uid, Content: payload}
			tr.observe(d, msg, start.Add(time.Duration(d+1)*50*time.Millisecond))
		}
	}
	r := summarize(tr, steps[0], start, time.Second)
	if r.ExpectedDevices != 24 || r.ReachedDevices != 24 || r.Confirm.N != 6 || r.LastPush.N != 6 ||
		r.Windows[0].Reached != 24 || r.Windows[0].Under100MS != 4 {
		t.Fatalf("sender counted in peer samples: %+v", r)
	}
}

func TestLiveCoverageCountsEachRecipientOnce(t *testing.T) {
	start := time.Now()
	tr := newTrial(time.Second)
	tr.samples["one"] = &sample{id: "one", from: "sender", body: "body", sender: 0, first: 1, last: 3,
		due: start, started: start, measured: true, sent: true, online: make([]uint64, 1)}
	tr.samples["skipped"] = &sample{id: "skipped", due: start, measured: true, skip: "scheduler_late"}
	msg := &imv1.Envelope{MsgId: "one", From: "sender", Content: "body", Seq: 1, Type: imv1.MsgType_MSG_TYPE_TEXT}
	tr.observe(0, msg, start.Add(5*time.Millisecond))
	tr.observe(0, msg, start.Add(6*time.Millisecond))
	tr.observe(1, msg, start.Add(25*time.Millisecond))
	tr.observe(1, msg, start.Add(30*time.Millisecond))
	tr.observe(2, msg, start.Add(2*time.Second))

	r := summarize(tr, scenario{kind: "group", rate: 1, members: 3}, start, time.Second)
	if r.Planned != 2 || r.Sent != 1 || r.Skipped["scheduler_late"] != 1 || r.Confirm.N != 1 ||
		r.Confirm.P50MS != 5 || r.ExpectedDevices != 2 || r.ReachedDevices != 1 || r.PushTimeout != 1 ||
		r.Push.N != 1 || r.Push.P50MS != 25 || r.CoveragePct != 50 || r.LastPush.N != 0 {
		t.Fatalf("unexpected result: %+v", r)
	}
}

func TestHaltRequiresConsecutiveFullWindows(t *testing.T) {
	pass := windowResult{Planned: 100, Sent: 100, Confirmed: 99}
	fail := windowResult{Planned: 100, Sent: 100, Confirmed: 98}
	r := trialResult{WindowSeconds: 90, Sent: 300, Windows: []windowResult{fail, pass, fail}}
	if r.mustHalt() {
		t.Fatal("isolated failing windows should not stop the sweep")
	}
	r.Windows = []windowResult{pass, fail, fail}
	if !r.mustHalt() {
		t.Fatal("consecutive failing windows should stop the sweep")
	}
	r.WindowSeconds = 75
	if r.mustHalt() {
		t.Fatal("a partial final window should not count as a full window")
	}
}

func TestGroupTimeoutWaitsForSendersBeforeReadingLedger(t *testing.T) {
	tr := newTrial(time.Second)
	tr.samples["ok"] = &sample{sent: true, sender: 0, ack: delivery{seq: 1}}
	tr.samples["slow"] = &sample{sent: true, sender: 2, measured: true, conv: "g:room"}
	tr.samples["slow-again"] = &sample{sent: true, sender: 2, measured: true, conv: "g:room"}
	tr.samples["skip"] = &sample{sender: 1, measured: true}
	pending := tr.pendingSenders()
	if len(pending) != 1 || pending[2] != "g:room" {
		t.Fatalf("must wait only for the unconfirmed sender: %v", pending)
	}
}
