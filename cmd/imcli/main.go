package main

import (
	"bufio"
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"flag"
	"fmt"
	"math/rand/v2"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/gorilla/websocket"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/auth"
	"im/internal/protocol"
)

const (
	defaultGateway      = "ws://127.0.0.1:8081/ws"
	syncLimit           = 100
	syncMinInterval     = 2 * time.Second
	syncMaxInterval     = 10 * time.Second
	syncResponseTimeout = 20 * time.Second
	readTimeout         = 90 * time.Second
	writeTimeout        = 5 * time.Second
	backoffMax          = 30 * time.Second
)

// imcli 是带本地水位缓存的验证客户端：启动先渲染缓存，在线定时或遇到缺口时增量 SYNC，断线退避重连。
// 用法: imcli -user alice -peer bob -password alice123  或  imcli -user alice -group <gid> -password alice123
func main() {
	addr := flag.String("addr", defaultGateway, "gateway websocket address")
	user := flag.String("user", "", "my user id")
	peer := flag.String("peer", "", "peer user id; mutually exclusive with -group")
	group := flag.String("group", "", "group id for group chat; mutually exclusive with -peer")
	list := flag.Bool("list", false, "list my direct conversations and exit")
	token := flag.String("token", "", "access token (debug override; skips login/refresh)")
	password := flag.String("password", "", "password for /login and auto refresh")
	httpAddr := flag.String("http", "http://127.0.0.1:8082", "logic auth http address")
	dir := flag.String("dir", ".imcli", "local cache root directory")
	flag.Parse()

	if *user == "" || (*token == "" && *password == "") {
		fmt.Fprintln(os.Stderr, "usage: imcli -user alice (-peer bob | -group <gid>) -password <pwd>  (or -token <access_token>)")
		os.Exit(1)
	}

	var convID, to string
	var err error
	if *list {
		if *peer != "" || *group != "" {
			fmt.Fprintln(os.Stderr, "-list must be used without -peer or -group")
			os.Exit(1)
		}
	} else {
		convID, to, err = targetConversation(*user, *peer, *group)
		if err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}
	userDir := filepath.Join(*dir, *user)
	if !safeCacheName(*user) {
		userDir = filepath.Join(*dir, ".encoded-users", cacheKey(*user))
	}
	c, err := openCache(userDir)
	if err != nil {
		fmt.Fprintln(os.Stderr, "open cache:", err)
		os.Exit(1)
	}
	if !*list {
		hist := c.history(convID)
		fmt.Printf("[cache] %d messages, watermark=%d\n", len(hist), c.watermark(convID))
		for _, m := range hist {
			fmt.Printf("[%s] %s\n", m.From, m.Content)
		}
	}

	var ac *authClient
	accessToken := *token
	if accessToken == "" {
		ac = newAuthClient(*httpAddr, *user, *password, userDir)
		accessToken, err = ac.ensureAccessToken()
		if err != nil {
			fmt.Fprintln(os.Stderr, "auth:", err)
			os.Exit(1)
		}
	}
	var claims auth.Claims
	// 客户端读 UID 只用于确认本地会话配置，Gateway 在握手时独立验签。
	if _, _, err := jwt.NewParser().ParseUnverified(accessToken, &claims); err != nil || claims.UID == "" {
		fmt.Fprintln(os.Stderr, "[auth] access token 缺少有效 UID")
		os.Exit(1)
	}
	if *user != claims.UID {
		fmt.Fprintf(os.Stderr, "[auth] -user 请使用账号登记的 UID %q\n", claims.UID)
		os.Exit(1)
	}
	if *list {
		if err := listDirectConversations(*httpAddr, accessToken, os.Stdout); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
		return
	}

	var explicitHTTP bool
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "http" {
			explicitHTTP = true
		}
	})
	c.environment = outboxEnvironment(*addr, *httpAddr, *token != "", explicitHTTP)
	if err := c.outbox(*user, convID).printPending(os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "[send] 无法读取待确认消息:", err)
		os.Exit(1)
	}

	lines := make(chan string)
	go scanLines(lines)

	// 重连独立 goroutine，主 goroutine 永远留在 stdin select 上：
	// 断线期间输入立即报错，不会被隐式排队到重连后发出。
	var cur atomic.Pointer[session]
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	connectionDone := make(chan bool, 1)
	go func() {
		connectionDone <- manageConn(ctx, &cur, *addr, accessToken, ac, c, convID, *user, to)
	}()

	for {
		select {
		case terminal := <-connectionDone:
			if terminal {
				os.Exit(1)
			}
			return
		case line, ok := <-lines:
			if !ok {
				if s := cur.Load(); s != nil {
					s.flush()
					s.close()
				}
				return
			}
			if s := cur.Load(); s != nil {
				s.sendInput(line)
			} else {
				fmt.Fprintln(os.Stderr, "[send] 连接不可用，消息未发送")
			}
		}
	}
}

// manageConn 维护"当前连接"：断线退避重连，先排入 SYNC 再把新连接发布给主 goroutine。
func manageConn(ctx context.Context, cur *atomic.Pointer[session], addr, token string, ac *authClient, c *cache, convID, user, peer string) (terminal bool) {
	backoff := time.Second
	retried401 := false
	for ctx.Err() == nil {
		ws, resp, err := websocket.DefaultDialer.DialContext(ctx, addr+"?token="+url.QueryEscape(token), nil)
		if err != nil {
			if ctx.Err() != nil {
				return false
			}
			if resp != nil && resp.StatusCode == 401 && ac != nil && !retried401 {
				retried401 = true
				t, rerr := ac.ensureAccessToken()
				if rerr != nil {
					fmt.Fprintln(os.Stderr, "renew token:", rerr)
					os.Exit(1)
				}
				token = t
				continue
			}
			d := withJitter(backoff)
			fmt.Fprintf(os.Stderr, "[reconnect] dial failed: %v; retry in %v\n", err, d.Round(time.Millisecond))
			select {
			case <-ctx.Done():
				return false
			case <-time.After(d):
			}
			backoff = nextBackoff(backoff, backoffMax)
			continue
		}
		backoff = time.Second
		retried401 = false
		fmt.Printf("[connected] %s -> %s\n", user, peer)

		sess := newSession(ws, c, convID, user, peer)
		sess.run()
		cur.Store(sess)
		select {
		case <-sess.done:
			cur.Store(nil)
			sess.close()
			if sess.terminal.Load() {
				return true
			}
			fmt.Fprintln(os.Stderr, "[disconnected] 准备重连…")
		case <-ctx.Done():
			return false // stdin EOF：主 goroutine 负责 flush + close
		}
	}
	return false
}

// targetConversation 推导会话目标：-peer 单聊（排序 convID，To=peer）与 -group 群聊
// （convID=To=g:<gid>）互斥，两者都空或都非空返回错误。
func targetConversation(user, peer, group string) (convID, to string, err error) {
	switch {
	case peer != "" && group != "":
		return "", "", fmt.Errorf("-peer and -group are mutually exclusive")
	case group != "":
		convID = protocol.GroupConversationID(group)
		return convID, convID, nil
	case peer != "":
		return conversationID(user, peer), peer, nil
	default:
		return "", "", fmt.Errorf("one of -peer or -group is required")
	}
}

// conversationID 必须与服务端 logic.convID 完全一致：uid 排序后拼接。
func conversationID(a, b string) string {
	return protocol.DirectConversationID(a, b)
}

func scanLines(lines chan<- string) {
	sc := bufio.NewScanner(os.Stdin)
	for sc.Scan() {
		if line := strings.TrimSpace(sc.Text()); line != "" {
			lines <- line
		}
	}
	close(lines)
}

func nextBackoff(cur, limit time.Duration) time.Duration {
	return min(cur*2, limit)
}

// withJitter 加 0~50% 随机抖动：大量客户端同时被断线时，重连时刻被打散，不会同一秒砸向 gateway。
func withJitter(d time.Duration) time.Duration {
	return d + time.Duration(rand.Int64N(int64(d/2)+1))
}

// session 管理一条 WS 连接的生命周期。出站帧全部走 sendCh + writePump，
// 与服务端同款单写者模式：readLoop（触发 SYNC）和主 goroutine（发消息）不直接写 conn。
type session struct {
	ws              *websocket.Conn
	cache           *cache
	outbound        pendingSends
	convID          string
	user            string
	peer            string
	sendCh          chan *imv1.Frame
	syncResults     chan bool // 每轮结束时通知 writePump 是否查到消息
	firstPollDelay  time.Duration
	syncMinInterval time.Duration
	syncMaxInterval time.Duration
	syncTimeout     time.Duration
	syncMu          sync.Mutex
	syncTimer       *time.Timer // 非 nil 表示已有一个 SYNC 在途，由 syncMu 保护
	done            chan struct{}
	closeOnce       sync.Once
	terminal        atomic.Bool
}

func newSession(ws *websocket.Conn, c *cache, convID, user, peer string) *session {
	return &session{
		ws:              ws,
		cache:           c,
		outbound:        c.outbox(user, convID),
		convID:          convID,
		user:            user,
		peer:            peer,
		sendCh:          make(chan *imv1.Frame, 256),
		syncResults:     make(chan bool, 1),
		firstPollDelay:  time.Duration(rand.Int64N(int64(syncMaxInterval))),
		syncMinInterval: syncMinInterval,
		syncMaxInterval: syncMaxInterval,
		syncTimeout:     syncResponseTimeout,
		done:            make(chan struct{}),
	}
}

func (s *session) run() {
	s.ws.SetReadLimit(protocol.MaxWebSocketFrameBytes)
	s.ws.SetReadDeadline(time.Now().Add(readTimeout))
	s.ws.SetPingHandler(func(appData string) error {
		s.ws.SetReadDeadline(time.Now().Add(readTimeout))
		return s.ws.WriteControl(websocket.PongMessage, []byte(appData), time.Now().Add(time.Second))
	})
	// 首个出站帧用于从现有水位补拉消息，含重连时错过的消息。
	s.requestSync(s.cache.watermark(s.convID))
	go s.writePump()
	go s.readLoop()
}

func (s *session) stop() {
	s.closeOnce.Do(func() {
		close(s.done)
		s.finishSync()
	})
}

// flush 在正常退出前等出站队列排空：stdin EOF 紧跟最后一条消息时，
// 不等待就直接 close 会让 writePump 在 select 里随机选中 done，最后一帧被丢弃。
func (s *session) flush() {
	for i := 0; i < 100 && len(s.sendCh) > 0; i++ {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(100 * time.Millisecond) // 队列空不代表最后一帧写完，给在途写留一个写周期
}

func (s *session) close() {
	s.ws.WriteControl(websocket.CloseMessage,
		websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""), time.Now().Add(time.Second))
	s.stop()
	s.ws.Close()
}

func (s *session) trySend(f *imv1.Frame) bool {
	select {
	case <-s.done:
		return false
	default:
	}
	select {
	case s.sendCh <- f:
		return true
	case <-s.done:
		return false
	default: // 队列满：背压，丢弃并提示，不阻塞读循环
		return false
	}
}

func (s *session) requestSync(since uint64) bool {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if s.syncTimer != nil {
		return false
	}
	if !s.trySend(&imv1.Frame{Payload: &imv1.Frame_SyncReq{SyncReq: &imv1.SyncRequest{
		ConvId: s.convID,
		Since:  since,
		Limit:  syncLimit,
	}}}) {
		return false
	}

	// SYNC 响应没有请求编号。超时后重连，避免迟到的响应被当成下一次请求的结果。
	var timer *time.Timer
	timer = time.AfterFunc(s.syncTimeout, func() {
		s.syncMu.Lock()
		pending := s.syncTimer == timer
		s.syncMu.Unlock()
		if pending {
			fmt.Fprintln(os.Stderr, "[sync] 等待响应超时，准备重连")
			s.stop()
		}
	})
	s.syncTimer = timer
	return true
}

func (s *session) finishSync() {
	s.syncMu.Lock()
	defer s.syncMu.Unlock()
	if s.syncTimer != nil {
		s.syncTimer.Stop()
		s.syncTimer = nil
	}
}

func (s *session) writePump() {
	poll := time.NewTimer(s.firstPollDelay)
	defer poll.Stop()
	interval := s.syncMinInterval
	firstPoll := true
	for {
		select {
		case <-poll.C:
			firstPoll = false
			// 请求入队后，等同步结果再安排下一次。队列满或已有请求时保留定时机会。
			if !s.requestSync(s.cache.watermark(s.convID)) {
				poll.Reset(interval)
			}
		case foundMessages := <-s.syncResults:
			if foundMessages {
				interval = s.syncMinInterval
			} else {
				interval = nextBackoff(interval, s.syncMaxInterval)
			}
			if !firstPoll {
				poll.Reset(interval)
			}
		case f := <-s.sendCh:
			data, err := proto.Marshal(f)
			if err != nil {
				fmt.Fprintln(os.Stderr, "marshal:", err)
				continue
			}
			s.ws.SetWriteDeadline(time.Now().Add(writeTimeout))
			if err := s.ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
				s.stop()
				return
			}
		case <-s.done:
			return
		}
	}
}

func (s *session) readLoop() {
	firstSync := true
	foundMessages := false
	for {
		_, data, err := s.ws.ReadMessage()
		if err != nil {
			s.stop()
			return
		}
		s.ws.SetReadDeadline(time.Now().Add(readTimeout))
		frame := &imv1.Frame{}
		if err := proto.Unmarshal(data, frame); err != nil {
			fmt.Fprintln(os.Stderr, "unmarshal:", err)
			continue
		}
		switch p := frame.Payload.(type) {
		case *imv1.Frame_Message:
			env := p.Message
			if env.GetType() == imv1.MsgType_MSG_TYPE_SYSTEM {
				if s.handleSystem(env) {
					return
				}
				continue
			}
			if env.GetType() != imv1.MsgType_MSG_TYPE_TEXT || !s.matchesConversation(env) {
				continue
			}
			m := StoredMsg{Seq: env.Seq, MsgID: env.MsgId, From: env.From, Content: env.Content, Ts: env.TimestampMs}
			s.confirmSend(env)
			committed, needSync := s.cache.applyPush(s.convID, m)
			render(committed)
			if needSync {
				s.requestSync(s.cache.watermark(s.convID))
			}
		case *imv1.Frame_SyncResp:
			resp := p.SyncResp
			if resp.GetConvId() != s.convID {
				continue
			}
			msgs := make([]StoredMsg, 0, len(resp.Messages))
			for _, env := range resp.Messages {
				s.confirmSend(env)
				msgs = append(msgs, StoredMsg{Seq: env.Seq, MsgID: env.MsgId, From: env.From, Content: env.Content, Ts: env.TimestampMs})
			}
			committed := s.cache.applySync(s.convID, msgs)
			render(committed)
			wm := s.cache.watermark(s.convID)
			if firstSync || len(committed) > 0 || resp.HasMore {
				fmt.Printf("\n[sync] +%d new, watermark=%d, has_more=%v\n> ", len(committed), wm, resp.HasMore)
			}
			firstSync = false
			foundMessages = foundMessages || len(msgs) > 0
			s.finishSync()
			// 分页继续立即拉。空页结束本轮，未补齐的缺口留给下一次定时 SYNC。
			if (resp.HasMore || len(msgs) > 0 && s.cache.hasPending(s.convID)) && s.requestSync(wm) {
				continue
			}
			select {
			case s.syncResults <- foundMessages:
			case <-s.done:
				return
			}
			foundMessages = false
		}
	}
}

func (s *session) handleSystem(env *imv1.Envelope) bool {
	if id := env.GetRequestMsgId(); id != "" {
		pending, err := s.outbound.get(id)
		if err != nil {
			fmt.Fprintln(os.Stderr, "[send] 读取待确认消息失败:", err)
		}
		if pending == nil {
			return false
		}
		if !env.GetRetryable() {
			if err := s.outbound.remove(id); err != nil {
				fmt.Fprintln(os.Stderr, "[send] 清理待确认消息失败:", err)
			}
		}
		fmt.Printf("\n[system] %s msg_id=%s\n> ", env.Content, id)
		return false
	}
	fmt.Printf("\n[system] %s\n> ", env.Content)
	if env.GetRequestConvId() == s.convID {
		s.finishSync()
		if !env.GetRetryable() {
			s.terminal.Store(true)
			s.stop()
			return true
		}
		select {
		case s.syncResults <- false:
		case <-s.done:
			return true
		}
	}
	return false
}

// 网关按账号投递，客户端只向当前会话的缓存写入消息。
func (s *session) matchesConversation(env *imv1.Envelope) bool {
	if strings.HasPrefix(s.convID, "g:") {
		return !env.Direct && env.To == s.convID
	}
	if !env.Direct && strings.HasPrefix(env.To, "g:") {
		return false
	}
	return (env.From == s.user && env.To == s.peer) || (env.From == s.peer && env.To == s.user)
}

func render(msgs []StoredMsg) {
	for _, m := range msgs {
		fmt.Printf("\n[%s] %s\n> ", m.From, m.Content)
	}
}

func newID() string {
	b := make([]byte, 8)
	crand.Read(b)
	return hex.EncodeToString(b)
}
