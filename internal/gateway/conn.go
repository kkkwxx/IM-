package gateway

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"log/slog"
	randv2 "math/rand/v2"
	"sync"
	"time"

	"github.com/gorilla/websocket"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/perf"
	"im/internal/protocol"
)

const (
	writeWait  = 10 * time.Second
	pongWait   = 60 * time.Second
	pingPeriod = 30 * time.Second
	sendQueue  = 256
	rpcTimeout = 3 * time.Second
)

// 群推送共享只读编码，单播仍由各自的 writePump 编码。
type outbound struct {
	*imv1.Frame
	encoded []byte
}

// conn 的并发模型：readPump 与 writePump 各一个 goroutine。
// gorilla/websocket 的写不并发安全，所有写操作必须经 sendCh 由 writePump 串行化。
type conn struct {
	id        string // 每连接唯一，路由表 field 键；多端共存与精确清理的基础
	userID    string
	ws        *websocket.Conn
	sendCh    chan *outbound
	closeCh   chan struct{}
	closeOnce sync.Once
	// 订阅和上次授权快照由 hub.mu 保护。refresh 合并突发通知。
	subscription *imv1.PresenceSubscribe
	snapshot     *imv1.PresenceSnapshot
	refresh      chan struct{}
}

func newConn(userID string, ws *websocket.Conn) *conn {
	return &conn{
		id:      newID(),
		userID:  userID,
		ws:      ws,
		sendCh:  make(chan *outbound, sendQueue),
		closeCh: make(chan struct{}),
		refresh: make(chan struct{}, 1),
	}
}

// trySend 非阻塞投递。队列满说明客户端消费过慢（背压），
// 返回 false 由调用方断开连接，而不是无界缓冲拖垮网关。
func (c *conn) trySend(f *imv1.Frame) bool {
	return c.enqueue(&outbound{Frame: f})
}

func (c *conn) enqueue(f *outbound) bool {
	select {
	case <-c.closeCh:
		return false
	case c.sendCh <- f:
		return true
	default:
		return false
	}
}

func (c *conn) shutdown() {
	c.closeOnce.Do(func() {
		close(c.closeCh)
		// 关闭底层连接以唤醒阻塞中的 ReadMessage
		c.ws.Close()
	})
}

func (c *conn) readPump(logic imv1.LogicClient, h *hub) {
	defer c.shutdown()

	c.ws.SetReadLimit(protocol.MaxWebSocketFrameBytes)
	c.ws.SetReadDeadline(time.Now().Add(pongWait))
	c.ws.SetPongHandler(func(string) error {
		return c.ws.SetReadDeadline(time.Now().Add(pongWait))
	})

	var lastTyping [2]time.Time
	var typing chan *imv1.TypingRequest
	ctx, stop := context.WithCancel(context.Background())
	defer stop()
	for {
		_, data, err := c.ws.ReadMessage()
		if err != nil {
			if websocket.IsUnexpectedCloseError(err, websocket.CloseGoingAway, websocket.CloseNormalClosure) {
				slog.Warn("connection read error", "user", c.userID, "err", err)
			}
			return
		}

		frame := &imv1.Frame{}
		if err := proto.Unmarshal(data, frame); err != nil {
			slog.Warn("malformed frame", "user", c.userID, "err", err)
			continue
		}
		switch p := frame.Payload.(type) {
		case *imv1.Frame_Message:
			c.handleMessage(logic, p.Message)
		case *imv1.Frame_SyncReq:
			c.handleSync(logic, p.SyncReq)
		case *imv1.Frame_TypingReq:
			req := p.TypingReq
			// 开始和停止分别限流，短输入也能及时停止。
			slot := 0
			if req.Active {
				slot = 1
			}
			if req.ConvId == "" || time.Since(lastTyping[slot]) < 500*time.Millisecond {
				continue
			}
			lastTyping[slot] = time.Now()
			req.UserId = c.userID
			// 输入状态允许合并。单个慢 RPC 不应阻塞消息、SYNC 或 Pong。
			if typing == nil {
				typing = make(chan *imv1.TypingRequest, 1)
				go forwardTyping(ctx, logic, typing)
			}
			// readPump 是唯一生产者，丢弃尚未转发的过期状态。
			select {
			case <-typing:
			default:
			}
			typing <- req
		case *imv1.Frame_PresenceSub:
			req := p.PresenceSub
			req.UserId = c.userID
			h.subscribe(c, req)
		}
	}
}

func forwardTyping(ctx context.Context, logic imv1.LogicClient, queue <-chan *imv1.TypingRequest) {
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-queue:
			rpc, cancel := context.WithTimeout(ctx, time.Second)
			_, _ = logic.Typing(rpc, req)
			cancel()
		}
	}
}

func (c *conn) handleMessage(logic imv1.LogicClient, env *imv1.Envelope) {
	if env.Type != imv1.MsgType_MSG_TYPE_TEXT || env.To == "" {
		return
	}
	env.From = c.userID // 强制改写为连接身份，防止客户端伪造发送者
	if env.MsgId == "" {
		env.MsgId = newID()
	}

	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	req := &imv1.SendMessageRequest{Envelope: env, ReturnAfterCommit: true}
	timer := perf.Start()
	resp, err := logic.SendMessage(ctx, req)
	if status.Code(err) == codes.Aborted {
		// 已关闭的序号不能再写入。复用消息 ID，在同一个 RPC 时间预算内重试一次。
		resp, err = logic.SendMessage(ctx, req)
	}
	cancel()
	perf.End(timer, "send_rpc")
	receipt := resp.GetEnvelope()
	if err != nil || receipt == nil {
		// 旧 Logic 只返回序号，无法据此确认原消息的内容。
		retryable := true
		if err != nil {
			slog.Error("logic.SendMessage failed", "user", c.userID, "err", err)
			retryable = canRetryRequest(err)
		}
		frame := systemFrame(c.userID, "消息发送失败，已拒绝")
		if retryable {
			frame.GetMessage().Content = "消息发送结果待确认"
		}
		frame.GetMessage().RequestMsgId = env.MsgId
		frame.GetMessage().Retryable = retryable
		c.reply(frame)
		return
	}
	c.reply(&imv1.Frame{Payload: &imv1.Frame_Message{Message: receipt}})
}

func (c *conn) handleSync(logic imv1.LogicClient, req *imv1.SyncRequest) {
	req.UserId = c.userID // 强制连接身份，logic 据此做会话成员校验，防越权同步
	ctx, cancel := context.WithTimeout(context.Background(), rpcTimeout)
	resp, err := logic.Sync(ctx, req)
	cancel()
	if err != nil {
		slog.Error("logic.Sync failed", "user", c.userID, "err", err)
		frame := systemFrame(c.userID, "同步失败，无法访问当前会话")
		frame.GetMessage().RequestConvId = req.ConvId
		frame.GetMessage().Retryable = canRetryRequest(err)
		if frame.GetMessage().Retryable {
			frame.GetMessage().Content = "同步失败，将重试"
		}
		c.reply(frame)
		return
	}
	c.reply(&imv1.Frame{Payload: &imv1.Frame_SyncResp{SyncResp: resp}})
}

func canRetryRequest(err error) bool {
	switch status.Code(err) {
	case codes.InvalidArgument, codes.AlreadyExists, codes.NotFound, codes.PermissionDenied,
		codes.Unauthenticated, codes.FailedPrecondition, codes.ResourceExhausted:
		return false
	default:
		return true
	}
}

func (c *conn) reply(frame *imv1.Frame) {
	if !c.trySend(frame) {
		c.shutdown()
	}
}

func (c *conn) writePump() {
	ticker := time.NewTicker(pingPeriod)
	defer func() {
		ticker.Stop()
		c.shutdown()
	}()

	for {
		select {
		case <-c.closeCh:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			c.ws.WriteMessage(websocket.CloseMessage,
				websocket.FormatCloseMessage(websocket.CloseNormalClosure, ""))
			return
		case f := <-c.sendCh:
			var timer time.Time
			if randv2.IntN(256) == 0 {
				timer = perf.Start()
			}
			data := f.encoded
			if data == nil {
				var err error
				data, err = proto.Marshal(f.Frame)
				if err != nil {
					slog.Error("marshal frame", "user", c.userID, "err", err)
					continue
				}
			}
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.BinaryMessage, data); err != nil {
				slog.Warn("connection write error", "user", c.userID, "err", err)
				return
			}
			if !timer.IsZero() {
				perf.End(timer, "write", "backlog", len(c.sendCh))
			}
		case <-ticker.C:
			c.ws.SetWriteDeadline(time.Now().Add(writeWait))
			if err := c.ws.WriteMessage(websocket.PingMessage, nil); err != nil {
				return
			}
		}
	}
}

func systemFrame(to, content string) *imv1.Frame {
	return &imv1.Frame{Payload: &imv1.Frame_Message{Message: &imv1.Envelope{
		MsgId:       newID(),
		Type:        imv1.MsgType_MSG_TYPE_SYSTEM,
		From:        "system",
		To:          to,
		Content:     content,
		TimestampMs: time.Now().UnixMilli(),
	}}}
}

func newID() string {
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		panic(err) // crypto/rand 失败意味着系统熵源异常，不可恢复
	}
	return hex.EncodeToString(b)
}
