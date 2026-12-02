package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

func TestPendingRetryAfterProcessRestart(t *testing.T) {
	dir := t.TempDir()
	restart := func() *session {
		c, err := openCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		return newSession(nil, c, "p:alice:bob", "alice", "bob")
	}
	first := restart()
	first.sendInput("on the way")
	if len(first.sendCh) != 1 {
		t.Fatal("first send was not accepted")
	}
	sent := (<-first.sendCh).GetMessage()
	// The process exits before learning whether Logic received the frame.
	second := restart()
	second.sendInput("/retry " + sent.MsgId)
	select {
	case frame := <-second.sendCh:
		if !proto.Equal(sent, frame.GetMessage()) {
			t.Fatalf("recovered %v, want %v", frame.GetMessage(), sent)
		}
	default:
		t.Fatal("restarted client could not retry the original envelope")
	}

	receipt := proto.Clone(sent).(*imv1.Envelope)
	second.confirmSend(receipt) // no persistence sequence yet
	receipt.Seq = 7
	receipt.Content = "different message"
	second.confirmSend(receipt)
	if pending, err := second.outbound.get(sent.MsgId); err != nil || !proto.Equal(pending, sent) {
		t.Fatalf("unverified receipt changed pending message: %v, %v", pending, err)
	}
	receipt.Content = sent.Content
	second.confirmSend(receipt)
	third := restart()
	third.sendInput("/retry " + sent.MsgId)
	if len(third.sendCh) != 0 {
		t.Fatal("confirmed message was still retried after restart")
	}
}

func TestPendingRecordedBeforeQueueAndIsolated(t *testing.T) {
	c := testCache(t)
	c.environment = "https://first.example"
	s := newSession(nil, c, "p:alice:bob", "alice", "bob")
	s.stop()
	s.sendInput("before connecting")
	if len(s.sendCh) != 0 {
		t.Fatal("closed session sent a message")
	}
	listing := func(account, conv string) string {
		t.Helper()
		var out bytes.Buffer
		if err := c.outbox(account, conv).printPending(&out); err != nil {
			t.Fatal(err)
		}
		return out.String()
	}
	if got := listing("alice", "p:alice:bob"); !strings.Contains(got, "before connecting") || !strings.Contains(got, "/retry ") {
		t.Fatalf("missing recoverable ID and content in %q", got)
	}
	if listing("bob", "p:alice:bob") != "" || listing("alice", "g:bob") != "" {
		t.Fatal("pending messages leaked across accounts or conversations")
	}
	c.environment = "https://second.example"
	if listing("alice", "p:alice:bob") != "" {
		t.Fatal("pending messages leaked across deployments")
	}
}

func TestPersistenceFailureDoesNotQueue(t *testing.T) {
	c := testCache(t)
	if err := os.WriteFile(filepath.Join(c.dir, ".outbox"), []byte("blocked"), 0600); err != nil {
		t.Fatal(err)
	}
	s := newSession(nil, c, "p:alice:bob", "alice", "bob")
	s.sendInput("cannot save")
	if len(s.sendCh) != 0 {
		t.Fatal("sent a frame without durable retry data")
	}
}

func TestTwoPendingWritersKeepIndependentMessages(t *testing.T) {
	dir := t.TempDir()
	sessionFor := func() *session {
		c, err := openCache(dir)
		if err != nil {
			t.Fatal(err)
		}
		return newSession(nil, c, "g:team", "alice", "g:team")
	}
	first, second := sessionFor(), sessionFor()
	done := make(chan struct{})
	go func() {
		first.sendInput("first")
		close(done)
	}()
	second.sendInput("second")
	<-done
	if len(first.sendCh) != 1 || len(second.sendCh) != 1 {
		t.Fatal("a concurrent writer failed to queue its message")
	}
	a, b := (<-first.sendCh).GetMessage(), (<-second.sendCh).GetMessage()
	groupReceipt := proto.Clone(a).(*imv1.Envelope)
	groupReceipt.Seq = 1
	directReceipt := proto.Clone(groupReceipt).(*imv1.Envelope)
	directReceipt.Direct = true // a direct chat with a UID named "g:team"
	second.confirmSend(directReceipt)
	second.sendInput("/retry " + a.MsgId)
	if len(second.sendCh) != 1 || !proto.Equal((<-second.sendCh).GetMessage(), a) {
		t.Fatal("direct receipt removed a group send or restart lost its envelope")
	}
	second.confirmSend(groupReceipt)
	third := sessionFor()
	var out bytes.Buffer
	if err := third.outbound.printPending(&out); err != nil {
		t.Fatal(err)
	}
	if got := out.String(); strings.Contains(got, a.MsgId) || !strings.Contains(got, b.MsgId) {
		t.Fatalf("clearing the first send changed the second: %q", got)
	}
}

func TestOutboxEnvironmentForTokenOverride(t *testing.T) {
	const logic = "https://EXAMPLE.test:443/logic/"
	first := outboxEnvironment("wss://gw1.test/ws", logic, true, true)
	second := outboxEnvironment("wss://gw2.test/ws", "https://example.test/logic", false, true)
	if first != second {
		t.Fatal("gateways for the same configured Logic service use distinct outboxes")
	}
	tokenOnly := outboxEnvironment("wss://gw1.test/ws", "http://127.0.0.1:8082", true, false)
	if tokenOnly == outboxEnvironment("wss://unrelated.test/ws", "http://127.0.0.1:8082", true, false) {
		t.Fatal("unrelated token-only deployments shared an outbox")
	}
}
