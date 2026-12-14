package logic

import (
	"context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"im/api/imv1"
	"testing"
)

func (f *fakeRoutes) Online(ctx context.Context, users []string) (map[string]bool, error) {
	result := map[string]bool{}
	for _, uid := range users {
		routes, err := f.Lookup(ctx, uid)
		if err != nil {
			return nil, err
		}
		result[uid] = len(routes) > 0
	}
	return result, nil
}
func (f *fakeStore) KnownDirectIDs(ctx context.Context, ids []string) ([]string, error) {
	for _, id := range ids {
		if id == "p:alice:bob" {
			return []string{id}, nil
		}
	}
	return nil, nil
}

type eventRecorder struct {
	fakePublisher
	calls []*imv1.PushRequest
}

func (r *eventRecorder) Publish(_ context.Context, _ string, p *imv1.PushRequest) (int64, error) {
	r.calls = append(r.calls, p)
	return 1, nil
}

func TestEventScope(t *testing.T) {
	ctx := context.Background()
	pub := new(eventRecorder)
	groups := newFakeGroupAccess()
	const gid = "0123456789abcdef"
	groups.add(gid, "alice", "bob", "carl")
	svc := NewService(newFakeStore(), nil, &fakeRoutes{byUID: map[string][]string{"alice": {"gw"}, "bob": {"one", "two"}}}, pub, groups)
	snap, err := svc.Watch(ctx, &imv1.PresenceSubscribe{UserId: "alice", ConvIds: []string{"p:alice:bob", "p:alice:eve", "p:bob:eve", "g:" + gid}})
	if err != nil || len(snap.Users) != 3 || snap.Users[1].Uid != "bob" || !snap.Users[1].Online || snap.Users[2].Online {
		t.Fatal(snap, err)
	}
	outsider, err := svc.Watch(ctx, &imv1.PresenceSubscribe{UserId: "eve", ConvIds: []string{"g:" + gid}})
	if err != nil || len(outsider.Users) > 0 {
		t.Fatal(outsider, err)
	}
	for _, id := range []string{"p:alice:eve", "p:bob:eve", "g:" + gid} {
		if _, err := svc.Typing(ctx, &imv1.TypingRequest{UserId: "eve", ConvId: id, Active: true}); status.Code(err) != codes.PermissionDenied {
			t.Fatal(id, err)
		}
	}
	if _, err := svc.Typing(ctx, &imv1.TypingRequest{UserId: "alice", ConvId: "p:alice:bob", Active: true}); err != nil {
		t.Fatal(err)
	}
	if len(pub.calls) != 2 || pub.calls[0].UserId != "bob" || pub.calls[0].Event.Uid != "alice" || pub.calls[0].Envelope != nil {
		t.Fatal(pub.calls)
	}
	pub.calls = nil
	delete(groups.groups[gid].members, "bob")
	svc.GroupChanged(ctx, imv1.EventType_GROUP_MEMBER_KICKED, gid, "bob")
	if len(pub.calls) != 3 {
		t.Fatal(pub.calls)
	}
	pub.calls = nil
	svc.InboxChanged(ctx, "alice", "p:alice:bob", imv1.EventType_READ_POSITION_UPDATED)
	if len(pub.calls) != 1 || pub.calls[0].UserId != "alice" {
		t.Fatal(pub.calls)
	}
}

func TestContactChangedTargetsBothAccountsWithoutRelationshipData(t *testing.T) {
	pub := new(eventRecorder)
	svc := NewService(newFakeStore(), nil, &fakeRoutes{byUID: map[string][]string{
		"alice": {"one"}, "bob": {"one", "two"}, "unrelated": {"two"},
	}}, pub, nil)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	svc.ContactsChanged(ctx, "alice", "bob")
	if len(pub.calls) != 3 {
		t.Fatalf("expected three targeted deliveries, got %v", pub.calls)
	}
	for i, uid := range []string{"alice", "bob", "bob"} {
		p := pub.calls[i]
		if p.UserId != uid || p.Envelope != nil || p.Event == nil || p.Event.Type != imv1.EventType_CONTACTS_UPDATED || p.Event.Uid != "" || p.Event.ConvId != "" {
			t.Fatalf("unexpected notification: %v", p)
		}
	}
}
