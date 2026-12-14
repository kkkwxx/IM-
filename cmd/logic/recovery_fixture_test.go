package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/exec"
	"slices"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/redis/go-redis/v9"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/auth"
	"im/internal/config"
	"im/internal/gateway"
	"im/internal/group"
	"im/internal/logic"
	"im/internal/protocol"
	"im/internal/pubsub"
	"im/internal/route"
	"im/internal/seq"
	"im/internal/store"
)

const (
	recoveryCrashID = "before-publish"
	recoveryExit    = 86
	recoveryWait    = 8 * time.Second
)

type crashAfterCommit struct{ *store.Store }

func (s crashAfterCommit) InsertMessage(ctx context.Context, m *store.Message) error {
	err := s.Store.InsertMessage(ctx, m)
	if err == nil && m.MsgID == recoveryCrashID {
		// Logic has neither published nor returned from SendMessage at this point.
		os.Exit(recoveryExit)
	}
	return err
}

type blockedGroupPush struct{ *group.Service }

func (blockedGroupPush) MemberUIDs(ctx context.Context, _ string) ([]string, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

// TestRecoveryProcess is launched only by the recovery fixture. Production
// binaries cannot select the fault-injection behavior.
func TestRecoveryProcess(t *testing.T) {
	role := os.Getenv("IM_RECOVERY_CHILD")
	if role == "" {
		return
	}
	ctx := t.Context()
	rdb := redis.NewClient(&redis.Options{Addr: os.Getenv("IM_RECOVERY_REDIS_ADDR")})
	defer rdb.Close()
	routes := route.New(rdb, route.DefaultTTL)
	addr := os.Getenv("IM_RECOVERY_LISTEN")
	if role == "gateway" {
		conn, err := grpc.NewClient(os.Getenv("IM_RECOVERY_LOGIC"), grpc.WithTransportCredentials(insecure.NewCredentials()))
		mustRecover(t, err)
		defer conn.Close()
		cfg := config.Gateway{WSAddr: addr, Addr: os.Getenv("IM_RECOVERY_GATEWAY")}
		server := gateway.NewServer(cfg, imv1.NewLogicClient(conn), []byte(os.Getenv("IM_RECOVERY_SECRET")), routes, rdb)
		mustRecover(t, server.Run(ctx))
		return
	}

	st, err := store.Open(ctx, os.Getenv("IM_RECOVERY_MYSQL_DSN"))
	mustRecover(t, err)
	defer st.Close()
	listener, err := net.Listen("tcp", addr)
	mustRecover(t, err)
	defer listener.Close()
	rpc := grpc.NewServer()
	defer rpc.Stop()
	allocator := seq.NewAllocator(rdb, st)
	publisher := pubsub.NewRedisPublisher(rdb)
	groups := group.NewService(st)
	switch role {
	case "blocked-group-push":
		logic.Register(rpc, st, allocator, routes, publisher, blockedGroupPush{groups})
	case "crash":
		logic.Register(rpc, crashAfterCommit{st}, allocator, routes, publisher, groups)
	case "logic", "manual-settlement":
		logic.Register(rpc, st, allocator, routes, publisher, groups)
	default:
		t.Fatalf("unknown recovery child role %q", role)
	}
	if role == "logic" {
		go runSeqSettlement(ctx, st)
	}
	mustRecover(t, rpc.Serve(listener))
}

type recoveryProcess struct {
	cmd  *exec.Cmd
	done chan struct{}
	err  error
	log  bytes.Buffer
}

func startRecoveryProcess(t *testing.T, role, addr, logicAddr, gatewayID, secret string) *recoveryProcess {
	t.Helper()
	exe, err := os.Executable()
	mustRecover(t, err)
	p := &recoveryProcess{cmd: exec.CommandContext(t.Context(), exe, "-test.run=^TestRecoveryProcess$"), done: make(chan struct{})}
	p.cmd.Env = append(os.Environ(),
		"IM_RECOVERY_CHILD="+role,
		"IM_RECOVERY_LISTEN="+addr,
		"IM_RECOVERY_LOGIC="+logicAddr,
		"IM_RECOVERY_GATEWAY="+gatewayID,
		"IM_RECOVERY_SECRET="+secret,
	)
	p.cmd.Stdout, p.cmd.Stderr = &p.log, &p.log
	mustRecover(t, p.cmd.Start())
	go func() {
		p.err = p.cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		select {
		case <-p.done:
		default:
			_ = p.cmd.Process.Kill()
			<-p.done
		}
		if t.Failed() {
			t.Logf("%s child on %s: %v\n%s", role, addr, p.err, p.log.String())
		}
	})
	return p
}

type recoveryLab struct {
	t                *testing.T
	ctx              context.Context
	st               *store.Store
	redis            *redis.Client
	run, secret      string
	sender, receiver string
	conv, logicAddr  string
}

func newRecoveryLab(t *testing.T, st *store.Store, rdb *redis.Client) *recoveryLab {
	t.Helper()
	run := rand.Text()[:12]
	l := &recoveryLab{t: t, ctx: t.Context(), st: st, redis: rdb, run: run, secret: rand.Text(),
		sender: "recovery_a_" + run, receiver: "recovery_b_" + run, logicAddr: recoveryAddr(t)}
	l.conv = protocol.DirectConversationID(l.sender, l.receiver)
	for _, name := range []string{l.sender, l.receiver} {
		// Access tokens are issued directly for these disposable fixtures.
		mustRecover(t, st.CreateUser(l.ctx, name, "fixture"))
	}
	return l
}

func recoveryAddr(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	mustRecover(t, err)
	defer listener.Close()
	return listener.Addr().String()
}

func (l *recoveryLab) startLogic(role string) *recoveryProcess {
	p := startRecoveryProcess(l.t, role, l.logicAddr, "", "", l.secret)
	recoveryEventually(l.t, recoveryWait, "Logic listener", func() bool {
		conn, err := net.DialTimeout("tcp", l.logicAddr, 100*time.Millisecond)
		if err == nil {
			conn.Close()
		}
		return err == nil
	})
	return p
}

type recoveryGateway struct {
	addr, id string
	proc     *recoveryProcess
}

func (l *recoveryLab) startGateway(name string) recoveryGateway {
	g := recoveryGateway{addr: recoveryAddr(l.t), id: "recovery-" + l.run + "-" + name}
	g.proc = startRecoveryProcess(l.t, "gateway", g.addr, l.logicAddr, g.id, l.secret)
	recoveryEventually(l.t, recoveryWait, "Gateway Redis subscription", func() bool {
		channel := pubsub.Channel(g.id)
		count, err := l.redis.PubSubNumSub(l.ctx, channel).Result()
		return err == nil && count[channel] == 1
	})
	return g
}

func (l *recoveryLab) connect(g recoveryGateway, uid string) *recoveryClient {
	l.t.Helper()
	token, err := auth.IssueAccessToken(uid, []byte(l.secret), time.Minute)
	mustRecover(l.t, err)
	endpoint := url.URL{Scheme: "ws", Host: g.addr, Path: "/ws", RawQuery: url.Values{"token": {token}}.Encode()}
	dialer := websocket.Dialer{HandshakeTimeout: 2 * time.Second}
	socket, _, err := dialer.DialContext(l.ctx, endpoint.String(), nil)
	if err != nil {
		l.t.Fatalf("WebSocket handshake failed on Gateway %s (%T)", g.id, err)
	}
	c := &recoveryClient{t: l.t, socket: socket, frames: make(chan observedRecoveryFrame, 32),
		done: make(chan struct{}), live: make(map[string]observedRecoveryFrame)}
	stop := make(chan struct{})
	go c.read(stop)
	l.t.Cleanup(func() {
		close(stop)
		socket.Close()
		<-c.done
	})
	recoveryEventually(l.t, recoveryWait, "Redis route for "+uid+" on "+g.id, func() bool {
		routes, err := route.New(l.redis, route.DefaultTTL).Lookup(l.ctx, uid)
		return err == nil && slices.Contains(routes, g.id)
	})
	return c
}

type observedRecoveryFrame struct {
	frame *imv1.Frame
	at    time.Time
}

type recoveryClient struct {
	t      *testing.T
	socket *websocket.Conn
	frames chan observedRecoveryFrame
	done   chan struct{}
	err    error
	live   map[string]observedRecoveryFrame
	cursor uint64
	synced []recoveryMessage
}

func (c *recoveryClient) read(stop <-chan struct{}) {
	defer close(c.done)
	defer close(c.frames)
	for {
		kind, data, err := c.socket.ReadMessage()
		if err != nil {
			c.err = err
			return
		}
		if kind != websocket.BinaryMessage {
			c.err = fmt.Errorf("unexpected WebSocket message kind %d", kind)
			return
		}
		frame := &imv1.Frame{}
		if err := proto.Unmarshal(data, frame); err != nil {
			c.err = err
			return
		}
		select {
		case c.frames <- observedRecoveryFrame{frame, time.Now()}:
		case <-stop:
			return
		}
	}
}

func (c *recoveryClient) write(frame *imv1.Frame) {
	c.t.Helper()
	data, err := proto.Marshal(frame)
	mustRecover(c.t, err)
	mustRecover(c.t, c.socket.SetWriteDeadline(time.Now().Add(2*time.Second)))
	mustRecover(c.t, c.socket.WriteMessage(websocket.BinaryMessage, data))
}

func (c *recoveryClient) send(peer, id, content string) time.Time {
	return c.sendText(peer, id, content, true)
}

func (c *recoveryClient) sendText(peer, id, content string, direct bool) time.Time {
	sent := time.Now()
	c.write(&imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
		To: peer, MsgId: id, Content: content, Direct: direct, Type: imv1.MsgType_MSG_TYPE_TEXT,
	}}})
	return sent
}

func (c *recoveryClient) next(label string, match func(*imv1.Frame) bool) observedRecoveryFrame {
	c.t.Helper()
	timeout := time.NewTimer(recoveryWait)
	defer timeout.Stop()
	for {
		select {
		case observed, ok := <-c.frames:
			if !ok {
				c.t.Fatalf("WebSocket closed while waiting for %s: %v", label, c.err)
			}
			if m := observed.frame.GetMessage(); m.GetType() == imv1.MsgType_MSG_TYPE_TEXT {
				c.live[m.MsgId] = observed
			}
			if match(observed.frame) {
				return observed
			}
		case <-timeout.C:
			c.t.Fatalf("timed out waiting for %s", label)
		}
	}
}

func (c *recoveryClient) message(id string) observedRecoveryFrame {
	c.t.Helper()
	return c.next(id, func(frame *imv1.Frame) bool {
		return frame.GetMessage().GetMsgId() == id
	})
}

func (c *recoveryClient) sync(conv string) *imv1.SyncResponse {
	c.t.Helper()
	c.write(&imv1.Frame{Payload: &imv1.Frame_SyncReq{SyncReq: &imv1.SyncRequest{ConvId: conv, Since: c.cursor}}})
	response := c.next("SYNC "+conv, func(frame *imv1.Frame) bool {
		return frame.GetSyncResp().GetConvId() == conv || frame.GetMessage().GetRequestConvId() == conv
	}).frame
	if msg := response.GetMessage(); msg != nil {
		if !msg.GetRetryable() {
			c.t.Fatalf("SYNC denied for %s: %s", conv, msg.GetContent())
		}
		return nil
	}
	page := response.GetSyncResp()
	for _, m := range page.GetMessages() {
		if m.Seq <= c.cursor {
			c.t.Fatalf("SYNC returned out-of-order or duplicate seq %d after %d", m.Seq, c.cursor)
		}
		c.cursor = m.Seq
		c.synced = append(c.synced, snapshot(m))
	}
	return page
}

func (c *recoveryClient) catchUp(conv string, want []recoveryMessage) {
	c.t.Helper()
	recoveryEventually(c.t, recoveryWait, "SYNC catch-up", func() bool {
		page := c.sync(conv)
		if page == nil || len(c.synced) < len(want) {
			return false
		}
		if !slices.Equal(c.synced, want) || page.GetHasMore() {
			c.t.Fatalf("device timeline = %+v, hasMore=%t, want %+v and no next page",
				c.synced, page.GetHasMore(), want)
		}
		return true
	})
}

func recoveryEventually(t *testing.T, wait time.Duration, label string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(wait)
	for {
		if check() {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %s waiting for %s", wait, label)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func mustRecover(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
