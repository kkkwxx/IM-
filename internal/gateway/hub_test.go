package gateway

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

// testConn 建立一条真实 WebSocket 连接用于测试（shutdown 需要真实 ws 才能唤醒读泵）。
func testConn(t *testing.T, userID string) *conn {
	t.Helper()
	up := websocket.Upgrader{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ws, err := up.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer ws.Close()
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
		}
	}))
	t.Cleanup(srv.Close)

	wsURL := "ws" + strings.TrimPrefix(srv.URL, "http")
	ws, _, err := websocket.DefaultDialer.Dial(wsURL, nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	c := newConn(userID, ws)
	t.Cleanup(c.shutdown)
	return c
}

func TestHubDeliver(t *testing.T) {
	h := newHub()
	c := testConn(t, "alice")
	h.register(c)

	env := &imv1.Envelope{MsgId: "m1", To: "alice"}
	if !h.deliver("alice", env) {
		t.Fatal("deliver to online user should succeed")
	}
	select {
	case got := <-c.sendCh:
		if got.GetMessage().GetMsgId() != "m1" {
			t.Fatalf("got msg %q, want m1", got.GetMessage().GetMsgId())
		}
	default:
		t.Fatal("envelope not queued")
	}

	if h.deliver("nobody", env) {
		t.Fatal("deliver to offline user should fail")
	}
}

func TestGroupPushIsolatesSlowDeviceAndNonMembers(t *testing.T) {
	h := newHub()
	slow, phone, desktop := testConn(t, "alice"), testConn(t, "alice"), testConn(t, "alice")
	bob, outsider := testConn(t, "bob"), testConn(t, "outsider")
	for _, c := range []*conn{slow, phone, desktop, bob, outsider} {
		h.register(c)
	}
	for range cap(slow.sendCh) {
		slow.sendCh <- &outbound{Frame: &imv1.Frame{}}
	}
	env := &imv1.Envelope{MsgId: "batch", To: "g:room"}
	h.deliverPush(&imv1.PushRequest{GroupUserIds: []string{"alice", "bob"}, Envelope: env})
	for _, c := range []*conn{phone, desktop, bob} {
		if len(c.sendCh) != 1 || (<-c.sendCh).GetMessage().GetMsgId() != "batch" {
			t.Fatalf("healthy device %s should get exactly one group message", c.id)
		}
	}
	select {
	case <-slow.closeCh:
	default:
		t.Fatal("full device queue was not disconnected")
	}
	if len(outsider.sendCh) != 0 {
		t.Fatal("non-member received group message")
	}
}

func TestPushRecipientFormats(t *testing.T) {
	h := newHub()
	c := testConn(t, "alice")
	h.register(c)
	env := &imv1.Envelope{MsgId: "legacy", To: "g:room"}
	h.deliverPush(&imv1.PushRequest{UserId: "alice", Envelope: env})
	if len(c.sendCh) != 1 || (<-c.sendCh).GetMessage().GetMsgId() != "legacy" {
		t.Fatal("lost legacy group message")
	}
	h.deliverPush(&imv1.PushRequest{UserId: "alice", GroupUserIds: []string{"bob"}, Envelope: env})
	h.deliverPush(&imv1.PushRequest{GroupUserIds: []string{"alice"}, Envelope: &imv1.Envelope{To: "g:room", Direct: true}})
	h.deliverPush(&imv1.PushRequest{GroupUserIds: []string{"alice"}, Event: &imv1.Event{}})
	if len(c.sendCh) != 0 {
		t.Fatal("invalid group batch was delivered")
	}
}

func TestHubRemoveOnlySelf(t *testing.T) {
	h := newHub()
	c1 := testConn(t, "alice")
	c2 := testConn(t, "alice")
	h.register(c1)
	h.register(c2) // 多端共存

	// c1 的读泵退出时可能调用 remove，但不能误删 c2
	h.remove("alice", c1)
	if !h.deliver("alice", &imv1.Envelope{MsgId: "m2"}) {
		t.Fatal("c2 should still be registered")
	}
	select {
	case got := <-c2.sendCh:
		if got.GetMessage().GetMsgId() != "m2" {
			t.Fatalf("got %q, want m2", got.GetMessage().GetMsgId())
		}
	default:
		t.Fatal("c2 queue empty")
	}
}

// M3 多端同步：同 uid 多设备共存，deliver 扇出到每台设备，不再踢旧登录。
func TestHubMultiDeviceCoexist(t *testing.T) {
	h := newHub()
	c1 := testConn(t, "alice")
	c2 := testConn(t, "alice")
	h.register(c1)
	h.register(c2)

	if !h.deliver("alice", &imv1.Envelope{MsgId: "m2"}) {
		t.Fatal("deliver should succeed")
	}
	for i, c := range []*conn{c1, c2} {
		select {
		case got := <-c.sendCh:
			if got.GetMessage().GetMsgId() != "m2" {
				t.Fatalf("device %d got %q, want m2", i, got.GetMessage().GetMsgId())
			}
		default:
			t.Fatalf("device %d should receive the fanout", i)
		}
		select {
		case <-c.closeCh:
			t.Fatalf("device %d must not be shut down", i)
		default:
		}
	}
}

func TestBackpressureKicksSlowConsumer(t *testing.T) {
	h := newHub()
	c := testConn(t, "slow")
	h.register(c)

	for i := 0; i < sendQueue; i++ {
		c.sendCh <- &outbound{Frame: &imv1.Frame{}}
	}
	if h.deliver("slow", &imv1.Envelope{MsgId: "overflow"}) {
		t.Fatal("deliver to full queue should fail (backpressure)")
	}
	select {
	case <-c.closeCh:
	default:
		t.Fatal("slow consumer should be disconnected")
	}
}

func TestGroupPushSharesEncodedFrame(t *testing.T) {
	h := newHub()
	a, b := testConn(t, "a"), testConn(t, "b")
	h.register(a)
	h.register(b)
	env := &imv1.Envelope{MsgId: "same", To: "g:room", Seq: 123, Content: "hello"}
	h.deliverPush(&imv1.PushRequest{GroupUserIds: []string{"a", "b"}, Envelope: env})
	if len(a.sendCh) != 1 || len(b.sendCh) != 1 {
		t.Fatal("missing delivery")
	}
	x, y := <-a.sendCh, <-b.sendCh
	if len(x.encoded) == 0 || len(y.encoded) == 0 || &x.encoded[0] != &y.encoded[0] {
		t.Fatal("duplicated serialization")
	}
	var frame imv1.Frame
	if err := proto.Unmarshal(x.encoded, &frame); err != nil || !proto.Equal(frame.GetMessage(), env) {
		t.Fatal("wrong wire payload", err)
	}
}
