package logic

import (
	"context"
	"errors"
	"log/slog"
	"math"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/perf"
	"im/internal/protocol"
	"im/internal/pubsub"
	"im/internal/store"
)

// 窄接口：logic 只依赖它用到的存储/发号能力，单测可用假件模拟每一步失败。
type messageStore interface {
	KnownDirectIDs(context.Context, []string) ([]string, error)
	FindUID(ctx context.Context, username string) (string, error)
	GetByMsgID(ctx context.Context, convID, msgID string) (*store.Message, error)
	InsertMessage(ctx context.Context, m *store.Message) error
	ListSettledMessages(ctx context.Context, convID string, since int64, limit int) ([]store.Message, error)
}

type seqAllocator interface {
	Alloc(ctx context.Context, convID string) (int64, error)
	Rebase(ctx context.Context, convID string) error
}

type routeLookup interface {
	LookupMany(ctx context.Context, uids []string) (map[string][]string, error)
	Online(context.Context, []string) (map[string]bool, error)
	Lookup(ctx context.Context, uid string) ([]string, error)
}

// groupAccess 是 logic 对群业务的最小依赖：发送鉴权、读权限、成员扇出列表。
type groupAccess interface {
	AuthorizeSend(ctx context.Context, groupID, uid string) error
	CanRead(ctx context.Context, groupID, uid string) (bool, error)
	MemberUIDs(ctx context.Context, groupID string) ([]string, error)
}

// Service 是业务层，承担可靠投递核心：先持久化并分配会话级 seq，再推送。
// 推送失败不影响可靠性，接收方上线后按 seq 增量同步补齐。
type Service struct {
	imv1.UnimplementedLogicServer
	store      messageStore
	alloc      seqAllocator
	routes     routeLookup
	pub        pubsub.Publisher
	groups     groupAccess
	groupSlots chan struct{}
	pushes     sync.WaitGroup
}

// WaitForPushes 在 gRPC 停止接收请求且处理器全部退出后调用，先于关闭 Redis 和 MySQL。
func (s *Service) WaitForPushes() { s.pushes.Wait() }

// 每个 Logic 独立限制群发送，覆盖鉴权到发布的整个生命周期。
// 默认数据库池为 50 个连接，群发送即使都在查库也只占不到一半。
const maxGroupInFlight = 24

func NewService(st messageStore, alloc seqAllocator, routes routeLookup, pub pubsub.Publisher, groups groupAccess) *Service {
	return &Service{store: st, alloc: alloc, routes: routes, pub: pub, groups: groups, groupSlots: make(chan struct{}, maxGroupInFlight)}
}

// convID 单聊会话键：双方 uid 排序拼接，保证 alice→bob 与 bob→alice 落在同一会话。
// M4 群聊会话键为 "g:{groupID}"（conv_id = Envelope.To），同一张 messages 表（读扩散时间线）。
func convID(a, b string) string {
	return protocol.DirectConversationID(a, b)
}

func (s *Service) SendMessage(ctx context.Context, req *imv1.SendMessageRequest) (*imv1.SendMessageResponse, error) {
	env := req.GetEnvelope()
	if env == nil || env.From == "" || env.To == "" || env.MsgId == "" {
		return nil, status.Error(codes.InvalidArgument, "envelope must have msg_id, from and to")
	}
	if env.Type != imv1.MsgType_MSG_TYPE_TEXT {
		return nil, status.Error(codes.InvalidArgument, "unsupported message type")
	}
	if utf8.RuneCountInString(env.MsgId) > protocol.MaxMessageIDRunes || strings.HasSuffix(env.MsgId, " ") {
		return nil, status.Error(codes.InvalidArgument, "invalid msg_id")
	}
	if utf8.RuneCountInString(env.Content) > protocol.MaxMessageRunes {
		return nil, status.Error(codes.InvalidArgument, "message content exceeds 4096 characters")
	}

	timer := perf.Start()
	conv := convID(env.From, env.To)
	isGroup := !env.Direct && strings.HasPrefix(env.To, "g:")
	handoff := false
	if isGroup {
		select {
		case s.groupSlots <- struct{}{}:
			defer func() {
				if !handoff {
					<-s.groupSlots
				}
			}()
		default:
			return nil, status.Error(codes.Unavailable, "group sends busy; retry with the same msg_id")
		}
		// 群会话：conv_id 即 Envelope.To；鉴权必须先于查重，防非成员探测消息存在性。
		conv = protocol.GroupConversationID(strings.TrimPrefix(env.To, "g:"))
		if err := s.groups.AuthorizeSend(ctx, strings.TrimPrefix(conv, "g:"), env.From); err != nil {
			switch {
			case errors.Is(err, store.ErrGroupNotFound):
				return nil, status.Error(codes.NotFound, "group not found")
			case errors.Is(err, store.ErrNotGroupMember):
				return nil, status.Error(codes.PermissionDenied, "not a group member")
			case errors.Is(err, store.ErrGroupDissolved):
				return nil, status.Error(codes.FailedPrecondition, "group dissolved")
			default:
				return nil, status.Errorf(codes.Internal, "group authorize: %v", err)
			}
		}
	} else if err := s.checkPeerUID(ctx, env.To); err != nil {
		return nil, err
	}

	perf.End(timer, "authorize")
	timer = perf.Start()
	// 1. 查重：落库成功但响应丢失的重试在这里幂等返回原 seq，不领新号。
	existing, err := s.store.GetByMsgID(ctx, conv, env.MsgId)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "dedup query: %v", err)
	}
	if existing != nil {
		return replayMessage(existing, env)
	}

	perf.End(timer, "dedup")
	timer = perf.Start()
	// 2. 领号：Redis 原子 INCR。未落库的序号由后台在结算时关闭。
	seq, err := s.alloc.Alloc(ctx, conv)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "seq alloc: %v", err)
	}

	perf.End(timer, "alloc")
	timer = perf.Start()
	// 3. 落库：唯一索引是幂等与防重号的最终防线。
	m := &store.Message{
		ConvID:    conv,
		Seq:       seq,
		MsgID:     env.MsgId,
		Sender:    env.From,
		Content:   env.Content,
		Hop:       env.Hop,
		CreatedAt: time.Now().UTC().Truncate(time.Millisecond),
	}
	if err := s.store.InsertMessage(ctx, m); err != nil {
		switch {
		case errors.Is(err, store.ErrSeqAborted), errors.Is(err, store.ErrDuplicateSeq):
			if rebaseErr := s.alloc.Rebase(ctx, conv); rebaseErr != nil {
				slog.Warn("seq rebase failed", "conv", conv, "err", rebaseErr)
			}
			if errors.Is(err, store.ErrDuplicateSeq) {
				slog.Warn("seq collision defense triggered", "conv", conv, "seq", seq, "msg_id", env.MsgId)
			}
			return nil, status.Error(codes.Aborted, "sequence unavailable; retry with the same msg_id")
		case errors.Is(err, store.ErrDuplicateMsg):
			// 并发重试竞态：查重与落库之间另一请求已插入。返回那条的 seq。
			existing, qerr := s.store.GetByMsgID(ctx, conv, env.MsgId)
			if qerr != nil || existing == nil {
				return nil, status.Errorf(codes.Internal, "dedup after conflict: %v", qerr)
			}
			return replayMessage(existing, env)
		default:
			// 落库失败绝不推送：否则接收方看到一条永远同步不到的消息。
			return nil, status.Errorf(codes.Internal, "persist: %v", err)
		}
	}

	perf.End(timer, "persist")

	committed := committedEnvelope(m)

	// Gateway 只需要提交回执。保留旧调用的同步订阅计数语义。
	if isGroup && req.GetReturnAfterCommit() {
		handoff = true
		s.pushes.Go(func() {
			defer func() { <-s.groupSlots }()
			pushCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			s.pushGroup(pushCtx, committedEnvelope(m))
		})
		return &imv1.SendMessageResponse{MsgId: committed.MsgId, Seq: committed.Seq, Envelope: committed}, nil
	}
	pushCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	delivered := false
	if isGroup {
		delivered = s.pushGroup(pushCtx, committed)
	} else {
		uids := []string{committed.To}
		if committed.From != committed.To {
			uids = append(uids, committed.From)
		}
		delivered = s.fanoutDirect(pushCtx, committed, uids)
	}
	return &imv1.SendMessageResponse{MsgId: committed.MsgId, Seq: committed.Seq, Delivered: delivered, Envelope: committed}, nil
}

func (s *Service) pushGroup(ctx context.Context, env *imv1.Envelope) bool {
	timer := perf.Start()
	uids, err := s.groups.MemberUIDs(ctx, strings.TrimPrefix(env.To, "g:"))
	perf.End(timer, "members")
	if err != nil {
		slog.Error("group member lookup failed", "conv", env.To, "err", err)
		return false
	}
	return s.fanoutGroup(ctx, env, uids)
}

func replayMessage(existing *store.Message, env *imv1.Envelope) (*imv1.SendMessageResponse, error) {
	if existing.Sender != env.From || existing.Content != env.Content {
		return nil, status.Error(codes.AlreadyExists, "msg_id belongs to a different message")
	}
	committed := committedEnvelope(existing)
	return &imv1.SendMessageResponse{MsgId: committed.MsgId, Seq: committed.Seq, Envelope: committed}, nil
}

// committedEnvelope 只使用持久化字段构造回执、实时推送和同步消息。
func committedEnvelope(m *store.Message) *imv1.Envelope {
	to := m.ConvID
	a, b, direct := protocol.DirectParticipants(m.ConvID)
	if direct {
		to = a
		if m.Sender == a {
			to = b
		}
	}
	return &imv1.Envelope{
		MsgId:       m.MsgID,
		Type:        imv1.MsgType_MSG_TYPE_TEXT,
		From:        m.Sender,
		To:          to,
		Content:     m.Content,
		Hop:         m.Hop,
		TimestampMs: m.CreatedAt.UnixMilli(),
		Seq:         uint64(m.Seq),
		Direct:      direct,
	}
}

func (s *Service) checkPeerUID(ctx context.Context, requested string) error {
	uid, err := s.store.FindUID(ctx, requested)
	if err != nil {
		return status.Error(codes.Internal, "lookup peer uid")
	}
	if uid == "" {
		return status.Error(codes.NotFound, "peer uid not found")
	}
	if uid != requested {
		return status.Error(codes.InvalidArgument, "use the account's registered UID")
	}
	return nil
}

// 成员快照按 UID 唯一，路由按 Gateway 去重。只把本机成员交给对应的 Gateway。
func (s *Service) fanoutGroup(ctx context.Context, env *imv1.Envelope, uids []string) bool {
	timer := perf.Start()
	routes, err := s.routes.LookupMany(ctx, uids)
	perf.End(timer, "routes")
	timer = perf.Start()
	if err != nil {
		slog.Error("group route lookup failed", "conv", env.To, "err", err)
	}
	byGateway := make(map[string][]string)
	for _, uid := range uids {
		for _, gw := range routes[uid] {
			byGateway[gw] = append(byGateway[gw], uid)
		}
	}
	n, err := s.pub.PublishGroup(ctx, byGateway, env)
	perf.End(timer, "publish")
	if err != nil {
		slog.Error("group publish failed", "conv", env.To, "err", err)
	}
	return n > 0
}

// fanoutDirect 包括发送者的多端副本，只统计接收方的订阅。
func (s *Service) fanoutDirect(ctx context.Context, env *imv1.Envelope, uids []string) bool {
	delivered := false
	for _, uid := range uids {
		gws, err := s.routes.Lookup(ctx, uid)
		if err != nil {
			slog.Error("route lookup failed", "uid", uid, "err", err)
			continue
		}
		for _, gw := range gws {
			subscribers, err := s.pub.Publish(ctx, gw, &imv1.PushRequest{UserId: uid, Envelope: env})
			if err != nil {
				slog.Error("publish failed", "gw", gw, "uid", uid, "err", err)
				continue
			}
			if subscribers > 0 && uid == env.To {
				delivered = true
			}
		}
	}
	return delivered
}

var _ imv1.LogicServer = (*Service)(nil)

const (
	defaultSyncLimit = 100
	maxSyncLimit     = 200
)

// singleChatPeers 解析单聊会话键 "p:a:b"，返回双方 uid。
// 群聊 "g:{groupID}" 不走此函数，成员校验由 groupAccess.CanRead 承担。
func singleChatPeers(conv string) (string, string, bool) {
	return protocol.DirectParticipants(conv)
}

// Sync 增量同步：客户端凭水位拉取 since < seq <= settled_seq 的消息。
// 安全：user_id 由 gateway 强制改写为连接身份，这里校验会话成员，防越权读他人会话。
func (s *Service) Sync(ctx context.Context, req *imv1.SyncRequest) (*imv1.SyncResponse, error) {
	if req.GetConvId() == "" || req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "sync must have conv_id and user_id")
	}
	if req.Since > math.MaxInt64 {
		return nil, status.Error(codes.InvalidArgument, "sync cursor exceeds maximum sequence")
	}
	isGroup := strings.HasPrefix(req.ConvId, "g:")
	conv := req.ConvId
	var a, b string
	if isGroup {
		gid := strings.TrimPrefix(req.ConvId, "g:")
		if gid == "" {
			return nil, status.Error(codes.InvalidArgument, "unsupported conv_id format")
		}
		// 群读权限只看当前成员关系：解散不阻断读历史，退群/被踢后不可读。
		conv = protocol.GroupConversationID(gid)
		ok, err := s.groups.CanRead(ctx, strings.TrimPrefix(conv, "g:"), req.UserId)
		if err != nil {
			return nil, status.Errorf(codes.Internal, "group read check: %v", err)
		}
		if !ok {
			return nil, status.Error(codes.PermissionDenied, "not a member of this conversation")
		}
	} else {
		var ok bool
		a, b, ok = singleChatPeers(req.ConvId)
		if !ok {
			return nil, status.Error(codes.InvalidArgument, "unsupported conv_id format")
		}
		if req.UserId != a && req.UserId != b {
			return nil, status.Error(codes.PermissionDenied, "not a member of this conversation")
		}
		peer := a
		if req.UserId == a {
			peer = b
		}
		if err := s.checkPeerUID(ctx, peer); err != nil && status.Code(err) != codes.NotFound {
			return nil, err
		}
	}

	limit := int(req.Limit)
	if limit <= 0 {
		limit = defaultSyncLimit
	}
	if limit > maxSyncLimit {
		limit = maxSyncLimit
	}

	// 多查一条判定 has_more，省一次 COUNT
	ms, err := s.store.ListSettledMessages(ctx, conv, int64(req.Since), limit+1)
	if err != nil {
		return nil, status.Errorf(codes.Internal, "sync query: %v", err)
	}
	hasMore := len(ms) > limit
	if hasMore {
		ms = ms[:limit]
	}

	envs := make([]*imv1.Envelope, len(ms))
	for i := range ms {
		envs[i] = committedEnvelope(&ms[i])
	}
	resp := &imv1.SyncResponse{ConvId: req.ConvId, Messages: envs, HasMore: hasMore}
	frame := &imv1.Frame{Payload: &imv1.Frame_SyncResp{SyncResp: resp}}
	if proto.Size(frame) <= protocol.MaxWebSocketFrameBytes {
		return resp, nil
	}

	// 按网关实际编码的外层 Frame 计量，包含 HasMore 和 protobuf 字段开销。
	resp.HasMore = true
	fitCount := sort.Search(len(envs), func(i int) bool {
		resp.Messages = envs[:i+1]
		return proto.Size(frame) > protocol.MaxWebSocketFrameBytes
	})
	if fitCount == 0 {
		return nil, status.Error(codes.ResourceExhausted, "sync message exceeds WebSocket frame limit")
	}
	resp.Messages = envs[:fitCount]
	return resp, nil
}

// Register 把业务服务挂到 gRPC server。
func Register(srv *grpc.Server, st messageStore, alloc seqAllocator, routes routeLookup, pub pubsub.Publisher, groups groupAccess) *Service {
	svc := NewService(st, alloc, routes, pub, groups)
	imv1.RegisterLogicServer(srv, svc)
	return svc
}
