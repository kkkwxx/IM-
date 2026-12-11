package gateway

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/config"
	"im/internal/pubsub"
	"im/internal/route"
)

type realtimeLogic struct {
	imv1.LogicClient
	typing  chan *imv1.TypingRequest
	watch   chan *imv1.PresenceSubscribe
	results chan *imv1.PresenceSnapshot
}

type stalledTyping struct {
	*realtimeLogic
	started chan struct{}
}

func (l *stalledTyping) Typing(ctx context.Context, _ *imv1.TypingRequest, _ ...grpc.CallOption) (*imv1.TypingResponse, error) {
	close(l.started)
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestTypingCannotBlockReader(t *testing.T) {
	l := &stalledTyping{&realtimeLogic{watch: make(chan *imv1.PresenceSubscribe, 1), results: make(chan *imv1.PresenceSnapshot, 1)}, make(chan struct{})}
	s := NewServer(config.Gateway{}, l, testSecret, newFakeRoutes(), nil)
	srv := httptest.NewServer(http.HandlerFunc(s.handleWS))
	defer srv.Close()
	ws := dialTestClient(t, srv.URL, "alice")
	send := func(f *imv1.Frame) {
		data, err := proto.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if err = ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
			t.Fatal(err)
		}
	}
	send(&imv1.Frame{Payload: &imv1.Frame_TypingReq{TypingReq: &imv1.TypingRequest{ConvId: "g:1", Active: true}}})
	select {
	case <-l.started:
	case <-time.After(time.Second):
		t.Fatal("typing not received")
	}
	send(&imv1.Frame{Payload: &imv1.Frame_PresenceSub{PresenceSub: &imv1.PresenceSubscribe{ConvIds: []string{"g:1"}}}})
	select {
	case <-l.watch:
	case <-time.After(700 * time.Millisecond):
		t.Fatal("slow typing RPC stalled the WebSocket reader")
	}
}

func (l *realtimeLogic) Typing(_ context.Context, r *imv1.TypingRequest, _ ...grpc.CallOption) (*imv1.TypingResponse, error) {
	l.typing <- r
	return &imv1.TypingResponse{}, nil
}
func (l *realtimeLogic) Watch(ctx context.Context, r *imv1.PresenceSubscribe, _ ...grpc.CallOption) (*imv1.PresenceSnapshot, error) {
	l.watch <- r
	select {
	case snap := <-l.results:
		return snap, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestWatchAndTyping(t *testing.T) {
	l := &realtimeLogic{typing: make(chan *imv1.TypingRequest, 16), watch: make(chan *imv1.PresenceSubscribe, 8), results: make(chan *imv1.PresenceSnapshot, 8)}
	s := NewServer(config.Gateway{}, l, testSecret, newFakeRoutes(), nil)
	srv := httptest.NewServer(http.HandlerFunc(s.handleWS))
	defer srv.Close()
	ws := dialTestClient(t, srv.URL, "alice")
	send := func(f *imv1.Frame) {
		t.Helper()
		b, err := proto.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		if err := ws.WriteMessage(websocket.BinaryMessage, b); err != nil {
			t.Fatal(err)
		}
	}
	for range 10 {
		send(&imv1.Frame{Payload: &imv1.Frame_TypingReq{TypingReq: &imv1.TypingRequest{UserId: "fake", ConvId: "g:1", Active: true}}})
	}
	subscribe := func(ids ...string) {
		send(&imv1.Frame{Payload: &imv1.Frame_PresenceSub{PresenceSub: &imv1.PresenceSubscribe{UserId: "fake", ConvIds: ids}}})
	}
	snapshot := &imv1.PresenceSnapshot{Users: []*imv1.PresenceState{{Uid: "bob", Online: true}}}
	l.results <- snapshot
	subscribe("g:1")
	ev := readFrame(t, ws).GetEvent()
	if ev.GetType() != imv1.EventType_PRESENCE || !proto.Equal(ev.Presence, snapshot) {
		t.Fatal(ev)
	}
	if r := <-l.watch; r.UserId != "alice" || r.ConvIds[0] != "g:1" {
		t.Fatal(r)
	}
	select {
	case r := <-l.typing:
		if r.UserId != "alice" || !r.Active {
			t.Fatal(r)
		}
	case <-time.After(time.Second):
		t.Fatal("no typing event")
	}
	s.hub.invalidatePresence("stranger")
	select {
	case <-l.watch:
		t.Fatal("unrelated watch refreshed")
	case <-time.After(350 * time.Millisecond):
	}
	if len(l.typing) != 0 {
		t.Fatal("typing burst was not limited")
	}
	l.results <- &imv1.PresenceSnapshot{}
	s.hub.invalidatePresence("bob")
	if ev := readFrame(t, ws).GetEvent(); ev.GetPresence() == nil || len(ev.Presence.Users) > 0 {
		t.Fatal(ev)
	}
	<-l.watch
	s.hub.invalidatePresence("bob")
	select {
	case <-l.watch:
		t.Fatal("revoked watch refreshed")
	case <-time.After(350 * time.Millisecond):
	}
	l.results <- snapshot
	subscribe("g:2")
	readFrame(t, ws)
	s.hub.deliverEvent("alice", &imv1.Event{Type: imv1.EventType_USER_TYPING, ConvId: "g:1"})
	s.hub.deliverEvent("alice", &imv1.Event{Type: imv1.EventType_USER_TYPING, ConvId: "g:2"})
	if got := readFrame(t, ws).GetEvent().GetConvId(); got != "g:2" {
		t.Fatal(got)
	}
}

func TestEventFanout(t *testing.T) {
	h := newHub()
	a, b, c := testConn(t, "alice"), testConn(t, "alice"), testConn(t, "bob")
	for _, v := range []*conn{a, b, c} {
		h.register(v)
	}
	e := &imv1.Event{Type: imv1.EventType_READ_POSITION_UPDATED}
	h.deliverEvent("alice", e)
	if len(a.sendCh) != 1 || len(b.sendCh) != 1 || len(c.sendCh) != 0 {
		t.Fatal("wrong event audience")
	}
	if (<-a.sendCh).GetEvent() != e {
		t.Fatal("event lost")
	}
}

func TestWatchReplacementDiscardsPendingResult(t *testing.T) {
	l := &realtimeLogic{watch: make(chan *imv1.PresenceSubscribe, 2), results: make(chan *imv1.PresenceSnapshot, 2)}
	s := NewServer(config.Gateway{}, l, testSecret, newFakeRoutes(), nil)
	c := testConn(t, "alice")
	s.hub.register(c)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go s.watchPresence(ctx, c)
	s.hub.subscribe(c, &imv1.PresenceSubscribe{ConvIds: []string{"g:old"}})
	select {
	case <-l.watch:
	case <-ctx.Done():
		t.Fatal("initial watch did not start")
	}
	s.hub.subscribe(c, &imv1.PresenceSubscribe{ConvIds: []string{"g:new"}})
	l.results <- &imv1.PresenceSnapshot{Users: []*imv1.PresenceState{{Uid: "old"}}}
	l.results <- &imv1.PresenceSnapshot{Users: []*imv1.PresenceState{{Uid: "new"}}}
	select {
	case f := <-c.sendCh:
		users := f.GetEvent().GetPresence().GetUsers()
		if len(users) != 1 || users[0].Uid != "new" {
			t.Fatalf("stale watch result: %v", users)
		}
	case <-ctx.Done():
		t.Fatal("no replacement snapshot")
	}
	s.hub.remove(c.userID, c)
	s.hub.mu.RLock()
	defer s.hub.mu.RUnlock()
	if len(s.hub.watchers) != 0 {
		t.Fatal("disconnected watcher retained")
	}
}

func TestMembershipChangeInvalidatesPendingWatch(t *testing.T) {
	l := &realtimeLogic{watch: make(chan *imv1.PresenceSubscribe, 2), results: make(chan *imv1.PresenceSnapshot, 2)}
	s := NewServer(config.Gateway{}, l, testSecret, newFakeRoutes(), nil)
	c := testConn(t, "alice")
	s.hub.register(c)
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	go s.watchPresence(ctx, c)
	s.hub.subscribe(c, &imv1.PresenceSubscribe{ConvIds: []string{"g:1"}})
	select {
	case <-l.watch:
	case <-ctx.Done():
		t.Fatal("watch not started")
	}
	s.hub.deliverEvent("alice", &imv1.Event{Type: imv1.EventType_GROUP_MEMBER_KICKED, Uid: "alice", ConvId: "g:1"})
	l.results <- &imv1.PresenceSnapshot{Users: []*imv1.PresenceState{{Uid: "old", Online: true}}}
	l.results <- &imv1.PresenceSnapshot{}
	for {
		select {
		case f := <-c.sendCh:
			if snapshot := f.GetEvent().GetPresence(); snapshot != nil {
				if len(snapshot.Users) != 0 {
					t.Fatal("old authorization leaked after removal")
				}
				return
			}
		case <-ctx.Done():
			t.Fatal("missing replacement snapshot")
		}
	}
}

func TestRedisPushAndPresenceInvalidation(t *testing.T) {
	addr := os.Getenv("IM_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("IM_TEST_REDIS_ADDR not set")
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	defer rdb.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	gw, peer := "gw-"+newID(), "peer-"+newID()
	tb := route.New(rdb, route.DefaultTTL)
	s := NewServer(config.Gateway{Addr: gw}, nil, testSecret, tb, rdb)
	c := testConn(t, "alice")
	s.hub.register(c)
	s.hub.mu.Lock()
	s.hub.replaceSnapshot(c, &imv1.PresenceSnapshot{Users: []*imv1.PresenceState{{Uid: peer}}})
	s.hub.mu.Unlock()
	done := make(chan struct{})
	go func() { defer close(done); s.subscribePush(ctx) }()
	defer func() { cancel(); <-done }()
	ev := &imv1.Event{Type: imv1.EventType_CONVERSATION_UPDATED, ConvId: "p:alice:bob"}
	for {
		n, err := pubsub.NewRedisPublisher(rdb).Publish(ctx, gw, &imv1.PushRequest{UserId: c.userID, Event: ev})
		if err != nil {
			t.Fatal(err)
		}
		if n > 0 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case got := <-c.sendCh:
		if !proto.Equal(got.GetEvent(), ev) {
			t.Fatal(got)
		}
	case <-ctx.Done():
		t.Fatal("no directed event")
	}
	if err := tb.Register(ctx, peer, "1", "remote"); err != nil {
		t.Fatal(err)
	}
	defer tb.Remove(context.Background(), peer, "1")
	select {
	case <-c.refresh:
	case <-ctx.Done():
		t.Fatal("remote route did not refresh subscription")
	}
}
