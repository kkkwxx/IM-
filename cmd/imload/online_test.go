package main

import (
	"im/api/imv1"
	"testing"
	"time"
)

func TestOnlineHistogramAndMask(t *testing.T) {
	start := time.Now()
	tr := newTrial(time.Second)
	tr.samples["m"] = &sample{sender: 500, id: "m", from: "s", last: 500, measured: true, sent: true, due: start, started: start, online: make([]uint64, 8)}
	msg := &imv1.Envelope{MsgId: "m", From: "s", Type: imv1.MsgType_MSG_TYPE_TEXT, Seq: 7}
	for i := 0; i < 500; i++ {
		delay := time.Duration(i)*time.Millisecond + 999*time.Nanosecond
		tr.observe(i, msg, start.Add(delay))
		tr.observe(i, msg, start.Add(delay+time.Millisecond))
	}
	r := summarize(tr, scenario{}, start, 30*time.Second)
	if r.Push.N != 500 || r.Push.P50MS != 249 || r.Push.P95MS != 474 || r.Push.P99MS != 494 || r.Windows[0].Under100MS != 100 || r.Push.Histogram[99] != 1 || r.LastPush.N != 1 {
		t.Fatalf("unexpected distribution %+v", r.Push)
	}
	msg.Seq++
	tr.observe(499, msg, start.Add(time.Second))
	if tr.anomalies != 1 {
		t.Fatal("inconsistent duplicate went unnoticed")
	}
}

func TestWarmupAndEarlyDelivery(t *testing.T) {
	start := time.Now()
	tr := newTrial(time.Second)
	sampleFor := func(id string, measured bool) *sample {
		s := &sample{sender: 1, id: id, from: "s", last: 1, measured: measured, due: start, started: start, online: make([]uint64, 1)}
		tr.samples[id] = s
		tr.observe(0, &imv1.Envelope{MsgId: id, From: "s", Type: imv1.MsgType_MSG_TYPE_TEXT, Seq: 7}, start.Add(time.Millisecond))
		return s
	}
	tr.markSent(sampleFor("warm", false))
	sampleFor("failed", true)
	tr.markSent(sampleFor("ok", true))
	r := summarize(tr, scenario{}, start, 30*time.Second)
	if r.Push.N != 1 || r.Sent != 1 || r.ReachedDevices != 1 {
		t.Fatalf("warmup or failed send counted: %v", r.Push)
	}
}
