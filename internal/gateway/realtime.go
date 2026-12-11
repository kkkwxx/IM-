package gateway

import (
	"context"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	"im/api/imv1"
)

func (c *conn) wakeWatch() {
	select {
	case c.refresh <- struct{}{}:
	default:
	}
}

// replaceSnapshot 同步更新反向索引。调用方持有 hub 写锁。
func (h *hub) replaceSnapshot(c *conn, snap *imv1.PresenceSnapshot) {
	for _, u := range c.snapshot.GetUsers() {
		set := h.watchers[u.Uid]
		delete(set, c)
		if len(set) == 0 {
			delete(h.watchers, u.Uid)
		}
	}
	c.snapshot = snap
	for _, u := range snap.GetUsers() {
		if h.watchers[u.Uid] == nil {
			h.watchers[u.Uid] = make(map[*conn]struct{})
		}
		h.watchers[u.Uid][c] = struct{}{}
	}
}

func (h *hub) subscribe(c *conn, req *imv1.PresenceSubscribe) {
	groups := 0
	for _, id := range req.ConvIds {
		if strings.HasPrefix(id, "g:") {
			groups++
		}
	}
	if groups > 1 || len(req.ConvIds)-groups > 100 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.replaceSnapshot(c, nil)
	c.subscription = req
	c.wakeWatch()
}

func (h *hub) invalidatePresence(uid string) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for c := range h.watchers[uid] {
		c.wakeWatch()
	}
}

// 每连接最多一个 Watch 在途。事件只负责唤醒，所有状态均取自 Logic 重新授权后的完整快照。
// 周期刷新覆盖网关崩溃、订阅中断、首次查询期间错过的上下线。
func (s *Server) watchPresence(ctx context.Context, c *conn) {
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-c.refresh:
		}
		s.hub.mu.RLock()
		req := c.subscription
		s.hub.mu.RUnlock()
		if req == nil {
			continue
		}
		rpc, cancel := context.WithTimeout(ctx, rpcTimeout)
		snap, err := s.logic.Watch(rpc, req)
		cancel()
		if err != nil || snap == nil {
			snap = &imv1.PresenceSnapshot{}
		}
		slow := false
		s.hub.mu.Lock()
		// 新请求取代旧请求，过期的 RPC 结果不能恢复已经取消的订阅。
		if c.subscription == req && s.hub.conns[c.userID][c.id] == c {
			if !proto.Equal(c.snapshot, snap) {
				s.hub.replaceSnapshot(c, snap)
				slow = !c.trySend(eventFrame(&imv1.Event{Type: imv1.EventType_PRESENCE, Presence: snap}))
			}
			if len(req.ConvIds) == 0 {
				c.subscription = nil
			}
		}
		s.hub.mu.Unlock()
		if slow {
			c.shutdown()
			return
		}
		// 合并快速切换会话和同一群内的密集变更，只保留最新订阅。
		select {
		case <-ctx.Done():
			return
		case <-time.After(250 * time.Millisecond):
		}
	}
}

func eventFrame(e *imv1.Event) *imv1.Frame {
	return &imv1.Frame{Payload: &imv1.Frame_Event{Event: e}}
}

func (h *hub) deliverEvent(uid string, e *imv1.Event) {
	h.mu.Lock()
	var targets []*conn
	for _, c := range h.conns[uid] {
		watching := slices.Contains(c.subscription.GetConvIds(), e.ConvId)
		switch e.Type {
		case imv1.EventType_USER_TYPING:
			if strings.HasPrefix(e.ConvId, "g:") && !watching {
				continue
			}
		case imv1.EventType_GROUP_MEMBER_JOINED, imv1.EventType_GROUP_MEMBER_LEFT, imv1.EventType_GROUP_MEMBER_KICKED, imv1.EventType_GROUP_DISBANDED:
			if watching {
				// watchPresence 用请求指针验证代次。旧 RPC 即使晚到也不能恢复旧权限。
				h.replaceSnapshot(c, nil)
				c.subscription = proto.Clone(c.subscription).(*imv1.PresenceSubscribe)
				c.wakeWatch()
			}
		}
		targets = append(targets, c)
	}
	h.mu.Unlock()
	frame := eventFrame(e)
	for _, c := range targets {
		c.reply(frame)
	}
}
