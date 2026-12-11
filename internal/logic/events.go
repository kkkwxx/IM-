package logic

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"im/api/imv1"
	"im/internal/protocol"
	"im/internal/store"
)

// Events are hints only. Delivery failure must not roll back committed state.
func (s *Service) emit(ctx context.Context, users []string, event *imv1.Event) {
	seen := make(map[string]bool, len(users))
	for _, uid := range users {
		if ctx.Err() != nil {
			return
		}
		if uid == "" || seen[uid] {
			continue
		}
		seen[uid] = true
		gateways, err := s.routes.Lookup(ctx, uid)
		if err != nil {
			slog.Warn("event route unavailable", "err", err)
			continue
		}
		for _, gw := range gateways {
			if _, err := s.pub.Publish(ctx, gw, &imv1.PushRequest{UserId: uid, Event: event}); err != nil {
				slog.Warn("event publish failed", "gateway", gw, "err", err)
			}
		}
	}
}

func (s *Service) InboxChanged(ctx context.Context, uid, id string, kind imv1.EventType) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	s.emit(ctx, []string{uid}, &imv1.Event{Type: kind, ConvId: id, Uid: uid})
}

func (s *Service) ContactsChanged(ctx context.Context, uid, peer string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
	defer cancel()
	s.emit(ctx, []string{uid, peer}, &imv1.Event{Type: imv1.EventType_CONTACTS_UPDATED})
}

func (s *Service) GroupChanged(ctx context.Context, kind imv1.EventType, gid, uid string) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
	defer cancel()
	gid = strings.ToLower(gid)
	// HTTP accepts username aliases. Route by the canonical account name.
	if kind == imv1.EventType_GROUP_MEMBER_KICKED {
		canonical, err := s.store.FindUID(ctx, uid)
		if err != nil || canonical == "" {
			slog.Warn("removed member unavailable", "err", err)
			return
		}
		uid = canonical
	}
	users := []string{}
	if kind == imv1.EventType_GROUP_MEMBER_LEFT || kind == imv1.EventType_GROUP_MEMBER_KICKED {
		users = append(users, uid)
	}
	members, err := s.groups.MemberUIDs(ctx, gid)
	if err != nil {
		slog.Warn("event recipients unavailable", "err", err)
	}
	s.emit(ctx, append(users, members...), &imv1.Event{Type: kind, ConvId: protocol.GroupConversationID(gid), Uid: uid})
}

func directOther(uid, id string) string {
	a, b, ok := protocol.DirectParticipants(id)
	if !ok {
		return ""
	}
	if a == uid {
		return b
	}
	if b == uid {
		return a
	}
	return ""
}

// Watch authorizes the requested conversations on every snapshot. Never reveal
// whether an unrelated or no-longer-visible user is connected.
func (s *Service) Watch(ctx context.Context, req *imv1.PresenceSubscribe) (*imv1.PresenceSnapshot, error) {
	uid := req.GetUserId()
	if uid == "" || len(req.ConvIds) > 101 {
		return nil, status.Error(codes.InvalidArgument, "invalid subscription")
	}
	peers := map[string]string{}
	group := ""
	for _, id := range req.ConvIds {
		if gid, ok := strings.CutPrefix(id, "g:"); ok {
			if group != "" || len(gid) != 16 || protocol.GroupConversationID(gid) != id {
				return nil, status.Error(codes.InvalidArgument, "invalid group subscription")
			}
			group = gid
		} else if peer := directOther(uid, id); peer != "" {
			peers[id] = peer
		}
	}
	if len(peers) > 100 {
		return nil, status.Error(codes.InvalidArgument, "too many conversations")
	}
	ids := make([]string, 0, len(peers))
	for id := range peers {
		ids = append(ids, id)
	}
	known, err := s.store.KnownDirectIDs(ctx, ids)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "conversation lookup failed")
	}
	users := []string{}
	for _, id := range known {
		if peer := peers[id]; peer != "" {
			users = append(users, peer)
		}
	}
	if group != "" {
		err := s.groups.AuthorizeSend(ctx, group, uid)
		if err == nil {
			members, err := s.groups.MemberUIDs(ctx, group)
			if err != nil {
				return nil, status.Error(codes.Unavailable, "group lookup failed")
			}
			if slices.Contains(members, uid) {
				users = append(users, members...)
			}
		} else if !groupUnavailable(err) {
			return nil, status.Error(codes.Unavailable, "group lookup failed")
		}
	}
	slices.Sort(users)
	users = slices.Compact(users)
	result := new(imv1.PresenceSnapshot)
	if len(users) == 0 {
		return result, nil
	}
	online, err := s.routes.Online(ctx, users)
	if err != nil {
		return nil, status.Error(codes.Unavailable, "presence unavailable")
	}
	for _, user := range users {
		result.Users = append(result.Users, &imv1.PresenceState{Uid: user, Online: online[user]})
	}
	return result, nil
}

func groupUnavailable(err error) bool {
	return errors.Is(err, store.ErrNotGroupMember) || errors.Is(err, store.ErrGroupNotFound) || errors.Is(err, store.ErrGroupDissolved)
}

func (s *Service) Typing(ctx context.Context, req *imv1.TypingRequest) (*imv1.TypingResponse, error) {
	uid, id := req.GetUserId(), req.GetConvId()
	denied := status.Error(codes.PermissionDenied, "conversation unavailable")
	if uid == "" {
		return nil, denied
	}
	var users []string
	if gid, ok := strings.CutPrefix(id, "g:"); ok {
		if len(gid) != 16 || protocol.GroupConversationID(gid) != id {
			return nil, denied
		}
		if err := s.groups.AuthorizeSend(ctx, gid, uid); err != nil {
			return nil, denied
		}
		members, err := s.groups.MemberUIDs(ctx, gid)
		if err != nil {
			return nil, status.Error(codes.Unavailable, "group lookup failed")
		}
		if !slices.Contains(members, uid) {
			return nil, denied
		}
		for _, member := range members {
			if member != uid {
				users = append(users, member)
			}
		}
	} else {
		peer := directOther(uid, id)
		if peer == "" || peer == uid {
			return nil, denied
		}
		known, err := s.store.KnownDirectIDs(ctx, []string{id})
		if err != nil {
			return nil, status.Error(codes.Unavailable, "conversation lookup failed")
		}
		if len(known) == 0 {
			return nil, denied
		}
		users = []string{peer}
	}
	s.emit(ctx, users, &imv1.Event{Type: imv1.EventType_USER_TYPING, ConvId: id, Uid: uid, Active: req.Active})
	return &imv1.TypingResponse{}, nil
}
