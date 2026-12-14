package logic

import (
	"context"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"im/api/imv1"
)

type blockedRoutes struct {
	*fakeRoutes
	unblock chan struct{}
}

func (r blockedRoutes) LookupMany(ctx context.Context, uids []string) (map[string][]string, error) {
	select {
	case <-r.unblock:
		return r.fakeRoutes.LookupMany(ctx, uids)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestGroupCommitReceiptAndAdmission(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	rig.svc.groupSlots = make(chan struct{}, 1)
	rig.groups.add("g1", "alice", "bob")
	unblock := make(chan struct{})
	resume := sync.OnceFunc(func() { close(unblock) })
	defer resume()
	rig.svc.routes = blockedRoutes{rig.routes, unblock}
	request := &imv1.SendMessageRequest{Envelope: groupEnv("g1"), ReturnAfterCommit: true}
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	resp, err := rig.svc.SendMessage(ctx, request)
	if err != nil || ctx.Err() != nil || resp.GetSeq() != 1 || resp.GetDelivered() || st.byMsg["g:g1|m1"] == nil || len(rig.pub.snapshot()) != 0 {
		t.Fatalf("expected durable receipt before publish: %v %v", resp, err)
	}
	cancel()
	// 归还的回执可以被调用方修改，后台任务必须有自己的不可变消息。
	resp.Envelope.Content = "changed"
	next := groupEnv("g1")
	next.MsgId = "m2"
	if _, err := send(t, rig.svc, next); status.Code(err) != codes.Unavailable || alloc.counter["g:g1"] != 1 {
		t.Fatal("overload consumed a sequence or was not retryable", err)
	}
	if _, err := send(t, rig.svc, textEnv("bob")); err != nil {
		t.Fatal("direct traffic starved", err)
	}
	resume()
	rig.svc.WaitForPushes()
	calls := rig.pub.snapshot()
	if len(calls) != 3 || calls[2].envelope.Content != "hi" {
		t.Fatal("canceled RPC lost or changed committed push", calls)
	}
	retry, err := rig.svc.SendMessage(t.Context(), request)
	rig.svc.WaitForPushes()
	if err != nil || retry.GetSeq() != 1 || len(rig.pub.snapshot()) != 3 {
		t.Fatal("replay published twice", err)
	}
	accepted, err := send(t, rig.svc, next)
	if err != nil || accepted.GetSeq() != 2 || !accepted.GetDelivered() {
		t.Fatal("retry after relief failed", err)
	}
}

func TestGroupAdmissionReleasedOnErrors(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.svc.groupSlots = make(chan struct{}, 1)
	rig.groups.add("g1", "bob")
	if _, err := send(t, rig.svc, groupEnv("g1")); status.Code(err) != codes.PermissionDenied {
		t.Fatal(err)
	}
	rig.groups.add("g1", "alice", "bob")
	st.insertErr = context.Canceled
	if _, err := send(t, rig.svc, groupEnv("g1")); status.Code(err) != codes.Internal {
		t.Fatal(err)
	}
	st.insertErr = nil
	if _, err := send(t, rig.svc, groupEnv("g1")); err != nil {
		t.Fatal("leaked group slot", err)
	}
}

func (f *fakePublisher) PublishGroup(ctx context.Context, targets map[string][]string, env *imv1.Envelope) (int64, error) {
	var hits int64
	var failure error
	for gw, uids := range targets {
		n, err := f.Publish(ctx, gw, &imv1.PushRequest{GroupUserIds: uids, Envelope: env})
		if err != nil {
			failure = err
		}
		hits += n
	}
	return hits, failure
}
