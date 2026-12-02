package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

func startTestSession(t *testing.T, c *cache, convID, to string, interval, timeout time.Duration) (*session, *websocket.Conn) {
	t.Helper()
	accepted := make(chan *websocket.Conn, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err == nil {
			accepted <- ws
		}
	}))
	t.Cleanup(srv.Close)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatal(err)
	}
	s := newSession(client, c, convID, "alice", to)
	s.firstPollDelay = 3 * interval
	s.syncMinInterval = interval
	s.syncMaxInterval = 5 * interval
	s.syncTimeout = timeout
	t.Cleanup(s.close)
	server := <-accepted
	t.Cleanup(func() { server.Close() })
	s.run()
	return s, server
}

func readTestSync(t *testing.T, ws *websocket.Conn) *imv1.SyncRequest {
	t.Helper()
	frame := readTestFrame(t, ws)
	if frame.GetSyncReq() == nil {
		t.Fatalf("expected sync request, got %v", frame)
	}
	return frame.GetSyncReq()
}

func readTestFrame(t *testing.T, ws *websocket.Conn) *imv1.Frame {
	t.Helper()
	ws.SetReadDeadline(time.Now().Add(2 * time.Second))
	_, data, err := ws.ReadMessage()
	if err != nil {
		t.Fatalf("read sync request: %v", err)
	}
	frame := &imv1.Frame{}
	if err := proto.Unmarshal(data, frame); err != nil {
		t.Fatal(err)
	}
	return frame
}

func TestSessionRetriesOriginalMessageAfterUnknownResult(t *testing.T) {
	const conv = "p:alice:bob"
	c := testCache(t)
	s, ws := startTestSession(t, c, conv, "bob", syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	s.sendInput("hello")
	sent := readTestFrame(t, ws).GetMessage()
	if sent.GetMsgId() == "" {
		t.Fatal("send should carry a message ID")
	}
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
		Type: imv1.MsgType_MSG_TYPE_SYSTEM, RequestMsgId: sent.MsgId, Retryable: true,
	}}})
	disconnectTestSession(t, s, ws)
	c, err := openCache(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	s, ws = startTestSession(t, c, conv, "bob", syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	s.sendInput("/retry " + sent.MsgId)
	retry := readTestFrame(t, ws).GetMessage()
	if !proto.Equal(sent, retry) {
		t.Fatalf("retry changed the envelope: %v versus %v", sent, retry)
	}
	retry.Seq = 1
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_Message{Message: retry}})
	disconnectTestSession(t, s, ws)
	if pending, err := s.outbound.get(sent.MsgId); err != nil || pending != nil || c.watermark(conv) != 1 {
		t.Fatalf("receipt should be cached and clear the pending message, got %v", pending)
	}
}

func TestSessionRecoversLostReceiptFromSyncAfterRestart(t *testing.T) {
	const conv = "p:alice:bob"
	c := testCache(t)
	s, ws := startTestSession(t, c, conv, "bob", syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	s.sendInput("committed before exit")
	stored := readTestFrame(t, ws).GetMessage()
	disconnectTestSession(t, s, ws)

	reopened, err := openCache(c.dir)
	if err != nil {
		t.Fatal(err)
	}
	s, ws = startTestSession(t, reopened, conv, "bob", syncMinInterval, syncResponseTimeout)
	if req := readTestSync(t, ws); req.Since != 0 {
		t.Fatalf("unexpected restart watermark %d", req.Since)
	}
	stored.Seq = 19
	stored.TimestampMs++ // Logic uses its own persistence time.
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{
		SyncResp: &imv1.SyncResponse{ConvId: conv, Messages: []*imv1.Envelope{stored}},
	}})
	disconnectTestSession(t, s, ws)
	pending, err := s.outbound.get(stored.MsgId)
	if err != nil || pending != nil || reopened.watermark(conv) != 19 {
		t.Fatalf("restart SYNC: pending=%v, err=%v, watermark=%d", pending, err, reopened.watermark(conv))
	}
}

func TestSessionStopsOnPermanentSyncFailure(t *testing.T) {
	const conv = "g:active"
	s, ws := startTestSession(t, testCache(t), conv, conv, syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
		Type: imv1.MsgType_MSG_TYPE_SYSTEM, RequestConvId: conv, Content: "同步失败，无法访问当前会话",
	}}})
	select {
	case <-s.done:
		if !s.terminal.Load() {
			t.Fatal("permanent sync failure should terminate the conversation")
		}
	case <-time.After(time.Second):
		t.Fatal("permanent sync failure should stop immediately")
	}
}

func writeTestFrame(t *testing.T, ws *websocket.Conn, frame *imv1.Frame) {
	t.Helper()
	data, err := proto.Marshal(frame)
	if err != nil {
		t.Fatal(err)
	}
	ws.SetWriteDeadline(time.Now().Add(2 * time.Second))
	if err := ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
		t.Fatal(err)
	}
}

func disconnectTestSession(t *testing.T, s *session, ws *websocket.Conn) {
	t.Helper()
	ws.Close()
	select {
	case <-s.done:
	case <-time.After(2 * time.Second):
		t.Fatal("client did not stop after disconnect")
	}
}

func TestSessionCachesOnlyActiveConversation(t *testing.T) {
	for _, tc := range []struct {
		name, convID, to string
		foreignFrom      string
		foreignTo        string
		activeFrom       string
		activeTo         string
	}{
		{"direct reply", "p:alice:bob", "bob", "carol", "alice", "bob", "alice"},
		{"own direct message", "p:alice:bob", "bob", "bob", "g:other", "alice", "bob"},
		{"group message", "g:active", "g:active", "bob", "g:other", "bob", "g:active"},
		{"direct sender named like the group", "g:active", "g:active", "g:active", "alice", "bob", "g:active"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := testCache(t)
			s, ws := startTestSession(t, c, tc.convID, tc.to, syncMinInterval, syncResponseTimeout)
			readTestSync(t, ws)
			for _, env := range []*imv1.Envelope{
				{Type: imv1.MsgType_MSG_TYPE_TEXT, From: tc.foreignFrom, To: tc.foreignTo, Seq: 1, Content: "foreign"},
				{Type: imv1.MsgType_MSG_TYPE_TEXT, From: tc.activeFrom, To: tc.activeTo, Seq: 1, Content: "active"},
			} {
				writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_Message{Message: env}})
			}
			disconnectTestSession(t, s, ws)
			if got := c.history(tc.convID); len(got) != 1 || got[0].Content != "active" {
				t.Fatalf("history = %+v, want only the active conversation message", got)
			}
		})
	}
}

func TestSessionIgnoresSyncForAnotherConversation(t *testing.T) {
	c := testCache(t)
	s, ws := startTestSession(t, c, "g:active", "g:active", syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	for _, groupID := range []string{"g:other", "g:active"} {
		resp := &imv1.SyncResponse{ConvId: groupID, Messages: []*imv1.Envelope{
			{Seq: 1, To: groupID, Content: groupID},
		}}
		writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{SyncResp: resp}})
	}
	disconnectTestSession(t, s, ws)
	if got := c.history("g:active"); len(got) != 1 || got[0].Content != "g:active" {
		t.Fatalf("history = %+v, want only the active sync result", got)
	}
}

func TestSessionRestartsInterruptedSyncOnReconnect(t *testing.T) {
	const convID = "p:alice:bob"
	c := testCache(t)
	c.applyPush(convID, msg(1, "already received"))
	s, ws := startTestSession(t, c, convID, "bob", syncMinInterval, syncResponseTimeout)
	readTestSync(t, ws)
	disconnectTestSession(t, s, ws)

	_, ws = startTestSession(t, c, convID, "bob", syncMinInterval, syncResponseTimeout)
	if req := readTestSync(t, ws); req.ConvId != convID || req.Since != 1 {
		t.Fatalf("retry = %+v, want %s from watermark 1", req, convID)
	}
}

func TestSessionPollsForMissedPushWithoutReconnect(t *testing.T) {
	const convID = "p:alice:bob"
	c := testCache(t)
	c.applyPush(convID, msg(1, "already received"))
	s, ws := startTestSession(t, c, convID, "bob", 25*time.Millisecond, time.Second)
	readTestSync(t, ws)
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{
		SyncResp: &imv1.SyncResponse{ConvId: convID},
	}})

	if req := readTestSync(t, ws); req.ConvId != convID || req.Since != 1 {
		t.Fatalf("periodic request = %v, want %s from watermark 1", req, convID)
	}
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{
		SyncResp: &imv1.SyncResponse{ConvId: convID, Messages: []*imv1.Envelope{
			{Seq: 2, Type: imv1.MsgType_MSG_TYPE_TEXT, From: "bob", To: "alice", Content: "missed push"},
		}},
	}})

	if req := readTestSync(t, ws); req.Since != 2 {
		t.Fatalf("next periodic request = %v, want watermark 2", req)
	}
	disconnectTestSession(t, s, ws)
	if got := c.history(convID); len(got) != 2 || got[1].Content != "missed push" {
		t.Fatalf("history = %+v, want the missed message", got)
	}
}

func TestSessionBacksOffAfterEmptySync(t *testing.T) {
	const convID = "p:alice:bob"
	const interval = 100 * time.Millisecond
	started := time.Now()
	_, ws := startTestSession(t, testCache(t), convID, "bob", interval, 2*time.Second)
	readTestSync(t, ws)
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{
		SyncResp: &imv1.SyncResponse{ConvId: convID, Messages: []*imv1.Envelope{
			{Seq: 1, Type: imv1.MsgType_MSG_TYPE_TEXT, From: "bob", To: "alice", Content: "history"},
		}},
	}})
	readTestSync(t, ws)
	if elapsed := time.Since(started); elapsed < 3*interval {
		t.Fatalf("first scheduled sync arrived after %v, want at least %v", elapsed, 3*interval)
	}
	beforeReply := time.Now()
	writeTestFrame(t, ws, &imv1.Frame{Payload: &imv1.Frame_SyncResp{
		SyncResp: &imv1.SyncResponse{ConvId: convID},
	}})
	readTestSync(t, ws)
	if delay := time.Since(beforeReply); delay < 150*time.Millisecond {
		t.Fatalf("next sync arrived after %v, want about 200ms after an empty page", delay)
	}
}

func TestSessionStopsAfterSyncResponseTimeout(t *testing.T) {
	s, ws := startTestSession(t, testCache(t), "p:alice:bob", "bob", 10*time.Millisecond, 50*time.Millisecond)
	readTestSync(t, ws)
	select {
	case <-s.done:
	case <-time.After(time.Second):
		t.Fatal("session is still waiting for the unanswered sync request")
	}
}

func TestSessionQueuesOnlyOneInFlightSync(t *testing.T) {
	s := newSession(nil, testCache(t), "p:alice:bob", "alice", "bob")
	t.Cleanup(s.stop)
	s.requestSync(1)
	s.requestSync(2)
	if len(s.sendCh) != 1 {
		t.Fatalf("queued %d sync requests, want 1", len(s.sendCh))
	}
	if req := (<-s.sendCh).GetSyncReq(); req.GetSince() != 1 {
		t.Fatalf("queued request = %+v, want sync from watermark 1", req)
	}
}
