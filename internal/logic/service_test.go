package logic

import (
	"context"
	"errors"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"im/api/imv1"
	"im/internal/store"
)

// fakeRoutes 内存版路由表：uid → gateway 集合，可注入查询失败。
type fakeRoutes struct {
	mu    sync.Mutex
	byUID map[string][]string
	err   error
}

func (f *fakeRoutes) Lookup(ctx context.Context, uid string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	return append([]string(nil), f.byUID[uid]...), nil
}

func (f *fakeRoutes) LookupMany(ctx context.Context, uids []string) (map[string][]string, error) {
	out := make(map[string][]string, len(uids))
	for _, uid := range uids {
		gws, err := f.Lookup(ctx, uid)
		if err != nil {
			return out, err
		}
		out[uid] = gws
	}
	return out, nil
}

type pushCall struct {
	gw       string
	members  string
	uid      string
	to       string
	msgID    string
	seq      uint64
	envelope *imv1.Envelope
}

// fakePublisher 记录每次定向发布的目标频道与载荷，可注入整体或单 gateway 失败。
type fakePublisher struct {
	mu             sync.Mutex
	calls          []pushCall
	err            error
	failGW         string
	unsubscribedGW string
}

func (f *fakePublisher) Publish(ctx context.Context, gw string, req *imv1.PushRequest) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return 0, f.err
	}
	if gw == f.failGW {
		return 0, errors.New("gateway channel down")
	}
	f.calls = append(f.calls, pushCall{gw: gw, uid: req.UserId, to: req.Envelope.To, msgID: req.Envelope.MsgId,
		members: strings.Join(req.GroupUserIds, ","),
		seq:     req.Envelope.Seq, envelope: proto.Clone(req.Envelope).(*imv1.Envelope)})
	if gw == f.unsubscribedGW {
		return 0, nil
	}
	return 1, nil
}

func (f *fakePublisher) snapshot() []pushCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]pushCall(nil), f.calls...)
}

func (f *fakePublisher) countFor(uid string) int {
	n := 0
	for _, c := range f.snapshot() {
		if c.uid == uid {
			n++
		}
	}
	return n
}

// fakeStore 内存版存储，保留两个唯一索引的冲突语义，可注入任意一步失败。
type fakeStore struct {
	mu             sync.Mutex
	byMsg          map[string]*store.Message // conv|msg_id
	bySeq          map[string]bool           // conv|seq
	getErr         error
	insertErr      error
	listErr        error
	lastLimit      int
	settledThrough *int64
}

func newFakeStore() *fakeStore {
	return &fakeStore{byMsg: map[string]*store.Message{}, bySeq: map[string]bool{}}
}

func (f *fakeStore) FindUID(_ context.Context, username string) (string, error) {
	return username, nil
}

func (f *fakeStore) GetByMsgID(ctx context.Context, convID, msgID string) (*store.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.getErr != nil {
		return nil, f.getErr
	}
	return f.byMsg[convID+"|"+msgID], nil
}

func (f *fakeStore) InsertMessage(ctx context.Context, m *store.Message) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.insertErr != nil {
		return f.insertErr
	}
	if _, ok := f.byMsg[m.ConvID+"|"+m.MsgID]; ok {
		return store.ErrDuplicateMsg
	}
	if f.bySeq[m.ConvID+"|"+strconv.FormatInt(m.Seq, 10)] {
		return store.ErrDuplicateSeq
	}
	f.byMsg[m.ConvID+"|"+m.MsgID] = m
	f.bySeq[m.ConvID+"|"+strconv.FormatInt(m.Seq, 10)] = true
	return nil
}

func (f *fakeStore) ListSettledMessages(ctx context.Context, convID string, since int64, limit int) ([]store.Message, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastLimit = limit
	if f.listErr != nil {
		return nil, f.listErr
	}
	var ms []store.Message
	for _, m := range f.byMsg {
		if f.settledThrough != nil && m.Seq > *f.settledThrough {
			continue
		}
		if m.ConvID == convID && m.Seq > since {
			ms = append(ms, *m)
		}
	}
	sort.Slice(ms, func(i, j int) bool { return ms[i].Seq < ms[j].Seq })
	if len(ms) > limit {
		ms = ms[:limit]
	}
	return ms, nil
}

func TestSyncWaitsForUnsettledGap(t *testing.T) {
	st := newFakeStore()
	watermark := int64(0)
	st.settledThrough = &watermark
	svc := newTestRig(st, newFakeAlloc()).svc
	ctx := context.Background()
	req := &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "bob", Limit: 1}
	if err := st.InsertMessage(ctx, &store.Message{ConvID: req.ConvId, Seq: 2, MsgID: "m2", Sender: "alice"}); err != nil {
		t.Fatal(err)
	}
	page, err := svc.Sync(ctx, req)
	if err != nil || len(page.GetMessages()) != 0 || page.GetHasMore() {
		t.Fatalf("unsettled transcript should return an empty final page, got %v, %v", page, err)
	}
	if err := st.InsertMessage(ctx, &store.Message{ConvID: req.ConvId, Seq: 1, MsgID: "m1", Sender: "alice"}); err != nil {
		t.Fatal(err)
	}
	watermark = 2
	page, err = svc.Sync(ctx, req)
	if err != nil || len(page.GetMessages()) != 1 || page.Messages[0].Seq != 1 || !page.GetHasMore() {
		t.Fatalf("settled first page should return seq 1 and has_more, got %v, %v", page, err)
	}
	req.Since = 1
	page, err = svc.Sync(ctx, req)
	if err != nil || len(page.GetMessages()) != 1 || page.Messages[0].Seq != 2 || page.GetHasMore() {
		t.Fatalf("settled second page should return seq 2, got %v, %v", page, err)
	}
}

// fakeAlloc 按会话单调发号，可注入失败。
type fakeAlloc struct {
	mu      sync.Mutex
	counter map[string]int64
	err     error
	calls   int
	rebases int
}

func newFakeAlloc() *fakeAlloc { return &fakeAlloc{counter: map[string]int64{}} }

func (f *fakeAlloc) Rebase(context.Context, string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.rebases++
	return nil
}

func TestSendCanRetryClosedSequenceWithSameMessageID(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	st.insertErr = store.ErrSeqAborted
	env := textEnv("bob")
	if resp, err := send(t, rig.svc, env); resp != nil || status.Code(err) != codes.Aborted {
		t.Fatalf("closed seq response = %v, %v, want Aborted", resp, err)
	}
	if alloc.rebases != 1 || len(rig.pub.snapshot()) != 0 {
		t.Fatal("closed seq should refresh the allocator without pushing")
	}
	st.insertErr = nil
	resp, err := send(t, rig.svc, env)
	if err != nil || resp.GetSeq() != 2 || resp.GetMsgId() != env.MsgId {
		t.Fatalf("retry = %v, %v, want new seq and unchanged msg_id", resp, err)
	}
}

func (f *fakeAlloc) Alloc(ctx context.Context, convID string) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if f.err != nil {
		return 0, f.err
	}
	f.counter[convID]++
	return f.counter[convID], nil
}

// fakeGroupAccess 内存版群访问控制，语义对齐 group.Service：
// AuthorizeSend 顺序为 群存在 → active → 当前成员；CanRead 只看当前成员关系（解散不阻断读）。
type fakeGroup struct {
	dissolved bool
	members   map[string]bool
}

type fakeGroupAccess struct {
	mu         sync.Mutex
	groups     map[string]*fakeGroup
	membersErr error // 注入 MemberUIDs 失败
	readErr    error // 注入 CanRead 失败
}

func newFakeGroupAccess() *fakeGroupAccess {
	return &fakeGroupAccess{groups: map[string]*fakeGroup{}}
}

func (f *fakeGroupAccess) add(gid string, uids ...string) *fakeGroup {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := &fakeGroup{members: map[string]bool{}}
	for _, u := range uids {
		g.members[u] = true
	}
	f.groups[gid] = g
	return g
}

func (f *fakeGroupAccess) AuthorizeSend(ctx context.Context, groupID, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.groups[groupID]
	if g == nil {
		return store.ErrGroupNotFound
	}
	if g.dissolved {
		return store.ErrGroupDissolved
	}
	if !g.members[uid] {
		return store.ErrNotGroupMember
	}
	return nil
}

func (f *fakeGroupAccess) CanRead(ctx context.Context, groupID, uid string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.readErr != nil {
		return false, f.readErr
	}
	g := f.groups[groupID]
	if g == nil {
		return false, nil
	}
	return g.members[uid], nil
}

func (f *fakeGroupAccess) MemberUIDs(ctx context.Context, groupID string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.membersErr != nil {
		return nil, f.membersErr
	}
	g := f.groups[groupID]
	if g == nil {
		return nil, store.ErrGroupNotFound
	}
	uids := make([]string, 0, len(g.members))
	for u := range g.members {
		uids = append(uids, u)
	}
	sort.Strings(uids)
	return uids, nil
}

// testRig 默认 alice/bob 各一台设备挂在 gw-1；测试可改 routes.byUID 模拟跨实例/多端/离线。
type testRig struct {
	svc    *Service
	routes *fakeRoutes
	pub    *fakePublisher
	groups *fakeGroupAccess
}

func newTestRig(st messageStore, alloc seqAllocator) *testRig {
	routes := &fakeRoutes{byUID: map[string][]string{"alice": {"gw-1"}, "bob": {"gw-1"}}}
	pub := &fakePublisher{}
	groups := newFakeGroupAccess()
	return &testRig{svc: NewService(st, alloc, routes, pub, groups), routes: routes, pub: pub, groups: groups}
}

func textEnv(to string) *imv1.Envelope {
	return &imv1.Envelope{MsgId: "m1", Type: imv1.MsgType_MSG_TYPE_TEXT, From: "alice", To: to, Content: "hi"}
}

func send(t *testing.T, svc *Service, env *imv1.Envelope) (*imv1.SendMessageResponse, error) {
	t.Helper()
	return svc.SendMessage(context.Background(), &imv1.SendMessageRequest{Envelope: env})
}

func TestSendMessageDelivered(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if !resp.Delivered || resp.MsgId != "m1" || resp.Seq != 1 {
		t.Fatalf("got %+v", resp)
	}
	// 扇出双方：接收方 bob 一份，发送方 alice 的其他设备一份（多端同步）
	calls := rig.pub.snapshot()
	if len(calls) != 2 || rig.pub.countFor("bob") != 1 || rig.pub.countFor("alice") != 1 {
		t.Fatalf("want one publish per party, got %+v", calls)
	}
	for _, c := range calls {
		if c.gw != "gw-1" || c.msgID != "m1" || c.seq != 1 {
			t.Fatalf("pushed payload wrong: %+v", c)
		}
	}
	if m := st.byMsg["p:alice:bob|m1"]; m == nil || m.Seq != 1 || m.Sender != "alice" {
		t.Fatalf("persisted message wrong: %+v", m)
	}
}

// 跨实例 + 接收方多端：bob 两台设备分属 gw-2/gw-3，alice 在 gw-1，三份定向发布缺一不可。
func TestFanoutCrossGatewayMultiDevice(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.routes.byUID["bob"] = []string{"gw-2", "gw-3"}

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil || !resp.Delivered {
		t.Fatalf("resp=%+v err=%v", resp, err)
	}
	calls := rig.pub.snapshot()
	if len(calls) != 3 {
		t.Fatalf("want 3 publishes (bob×2 + alice×1), got %+v", calls)
	}
	seen := map[string]bool{}
	for _, c := range calls {
		seen[c.gw+"|"+c.uid] = true
		if c.seq != resp.Seq || c.msgID != "m1" {
			t.Fatalf("payload wrong: %+v", c)
		}
	}
	for _, want := range []string{"gw-2|bob", "gw-3|bob", "gw-1|alice"} {
		if !seen[want] {
			t.Fatalf("missing publish target %s, got %+v", want, calls)
		}
	}
}

// 接收方离线但发送方多端在线：delivered=false，但发送方其他设备仍要收到同步副本。
func TestSenderMultiDeviceWhenRecipientOffline(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	rig.routes.byUID["alice"] = []string{"gw-1", "gw-2"}
	delete(rig.routes.byUID, "bob")

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Delivered || resp.Seq != 1 {
		t.Fatalf("offline recipient: delivered=false with seq, got %+v", resp)
	}
	if rig.pub.countFor("alice") != 2 || rig.pub.countFor("bob") != 0 {
		t.Fatalf("sender devices must be synced, got %+v", rig.pub.snapshot())
	}
}

func TestConvIDSymmetric(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())

	if _, err := send(t, rig.svc, textEnv("bob")); err != nil {
		t.Fatal(err)
	}
	reply := &imv1.Envelope{MsgId: "m2", Type: imv1.MsgType_MSG_TYPE_TEXT, From: "bob", To: "alice", Content: "yo"}
	resp, err := send(t, rig.svc, reply)
	if err != nil {
		t.Fatal(err)
	}
	// 双向消息必须落同一会话、共享同一 seq 序列
	if resp.Seq != 2 || st.byMsg["p:alice:bob|m2"] == nil {
		t.Fatalf("reply should share conversation, resp=%+v", resp)
	}
}

func TestSendMessageOffline(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	rig.routes.byUID = map[string][]string{} // 双方都不在线

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Delivered || resp.Seq != 1 || len(rig.pub.snapshot()) != 0 {
		t.Fatalf("offline: stored with seq, no publishes, got %+v", resp)
	}
}

func TestPushFailureIsNotSendFailure(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.pub.err = errors.New("redis down")

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatalf("push channel failure must not fail the send: %v", err)
	}
	if resp.Delivered || resp.Seq != 1 || st.byMsg["p:alice:bob|m1"] == nil {
		t.Fatalf("message must be persisted despite push failure, resp=%+v", resp)
	}
}

// 接收方所在 gateway 频道故障：delivered=false，但发送方副本照常发布（部分失败不扩散）。
func TestPartialPublishFailure(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	rig.routes.byUID["bob"] = []string{"gw-2"}
	rig.pub.failGW = "gw-2"

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Delivered || resp.Seq != 1 {
		t.Fatalf("recipient channel down: delivered=false, got %+v", resp)
	}
	if rig.pub.countFor("alice") != 1 || rig.pub.countFor("bob") != 0 {
		t.Fatalf("sender copy must survive partial failure, got %+v", rig.pub.snapshot())
	}
}

func TestDeliveredRequiresRelevantSubscriber(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	rig.groups.add("g1", "alice", "bob")
	rig.pub.unsubscribedGW = "gw-stale"
	rig.routes.byUID["bob"] = []string{"gw-stale"}
	dm, err := send(t, rig.svc, textEnv("bob"))
	if err != nil || dm.GetDelivered() {
		t.Fatalf("private message with only sender subscribed = %v, %v", dm, err)
	}
	group, err := send(t, rig.svc, groupEnv("g1"))
	if err != nil || !group.GetDelivered() {
		t.Fatalf("group message with sender subscribed = %v, %v", group, err)
	}
	rig.routes.byUID["alice"] = []string{"gw-stale"}
	next := groupEnv("g1")
	next.MsgId = "m2"
	group, err = send(t, rig.svc, next)
	if err != nil || group.GetDelivered() || group.GetSeq() == 0 {
		t.Fatalf("group message with stale routes = %v, %v", group, err)
	}
}

// 路由查询失败只降级推送，绝不失败发送——真相已落库，SYNC 兜底。
func TestRouteLookupFailureDoesNotFailSend(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.routes.err = errors.New("redis down")

	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatalf("route lookup failure must not fail the send: %v", err)
	}
	if resp.Delivered || resp.Seq != 1 || st.byMsg["p:alice:bob|m1"] == nil {
		t.Fatalf("persisted despite lookup failure, resp=%+v", resp)
	}
	if len(rig.pub.snapshot()) != 0 {
		t.Fatal("no publish possible when lookup fails")
	}
}

func TestInvalidEnvelope(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	for _, env := range []*imv1.Envelope{
		{Type: imv1.MsgType_MSG_TYPE_TEXT, From: "alice"},                     // 缺 to
		{Type: imv1.MsgType_MSG_TYPE_TEXT, From: "alice", To: "bob"},          // 缺 msg_id
		{MsgId: "m1", Type: imv1.MsgType_MSG_TYPE_SYSTEM, From: "a", To: "b"}, // 非法类型
	} {
		_, err := send(t, rig.svc, env)
		if status.Code(err) != codes.InvalidArgument {
			t.Fatalf("want InvalidArgument for %+v, got %v", env, err)
		}
	}
}

// 思考题场景：领号成功但落库失败 → 重试领新号，旧号成空洞，不重号。
func TestRetryAfterPersistFailureGetsNewSeq(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)

	st.insertErr = errors.New("db down")
	if _, err := send(t, rig.svc, textEnv("bob")); status.Code(err) != codes.Internal {
		t.Fatalf("persist failure must fail the send, got %v", err)
	}
	if len(rig.pub.snapshot()) != 0 {
		t.Fatal("must NOT push when persist failed")
	}

	st.insertErr = nil
	resp, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.Seq != 2 {
		t.Fatalf("retry should get fresh seq 2 (1 is a harmless gap), got %d", resp.Seq)
	}
	if st.bySeq["p:alice:bob|1"] {
		t.Fatal("seq 1 must remain unoccupied")
	}
}

// 落库成功但响应丢失 → 重试幂等返回原 seq，不领新号、不重复推送。
func TestRetryAfterSuccessIsIdempotent(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)

	r1, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	pushesAfterFirst := len(rig.pub.snapshot())
	r2, err := send(t, rig.svc, textEnv("bob"))
	if err != nil {
		t.Fatal(err)
	}
	if r1.Seq != r2.Seq || alloc.calls != 1 || len(rig.pub.snapshot()) != pushesAfterFirst || len(st.byMsg) != 1 {
		t.Fatalf("retry must be idempotent: r1=%+v r2=%+v allocCalls=%d pushes=%d rows=%d",
			r1, r2, alloc.calls, len(rig.pub.snapshot()), len(st.byMsg))
	}
}

func TestCommittedEnvelopeMatchesReplayAndSync(t *testing.T) {
	for _, tc := range []struct {
		name, to, conv, canonicalTo string
		direct                      bool
	}{
		{"dm", "bob", "p:alice:bob", "bob", true},
		{"group", "g:G1", "g:g1", "g:g1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestRig(newFakeStore(), newFakeAlloc())
			rig.groups.add("g1", "alice", "bob")
			request := textEnv(tc.to)
			request.TimestampMs, request.Seq, request.Hop = 1, 999, 2
			request.RequestMsgId, request.RequestConvId, request.Retryable = "spoof", "spoof", true
			first, err := send(t, rig.svc, proto.Clone(request).(*imv1.Envelope))
			if err != nil {
				t.Fatal(err)
			}
			committed := first.GetEnvelope()
			if committed == nil || committed.MsgId != request.MsgId || committed.Seq != 1 || committed.TimestampMs <= 1 ||
				committed.To != tc.canonicalTo || committed.Direct != tc.direct || committed.Hop != 2 ||
				committed.RequestMsgId != "" || committed.RequestConvId != "" || committed.Retryable {
				t.Fatalf("unexpected committed message %v", committed)
			}
			for _, pushed := range rig.pub.snapshot() {
				if !proto.Equal(pushed.envelope, committed) {
					t.Fatalf("pushed %v, want committed message %v", pushed.envelope, committed)
				}
			}
			request.TimestampMs, request.Hop = 2, 9
			replay, err := send(t, rig.svc, request)
			if err != nil || !proto.Equal(committed, replay.GetEnvelope()) || replay.GetDelivered() {
				t.Fatalf("replay %v, %v, want original message %v", replay, err, committed)
			}
			page, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: tc.conv, UserId: "alice"})
			if err != nil || len(page.GetMessages()) != 1 || !proto.Equal(committed, page.Messages[0]) {
				t.Fatalf("sync %v, %v, want committed message %v", page, err, committed)
			}
		})
	}
}

func TestReplayRejectsChangedContentOrSender(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	if _, err := send(t, rig.svc, textEnv("bob")); err != nil {
		t.Fatal(err)
	}
	changed := textEnv("bob")
	changed.Content = "new content"
	otherSender := textEnv("alice")
	otherSender.From = "bob"
	for _, env := range []*imv1.Envelope{changed, otherSender} {
		if _, err := send(t, rig.svc, env); status.Code(err) != codes.AlreadyExists {
			t.Fatalf("replay with altered message = %v, want AlreadyExists", err)
		}
	}
	if alloc.calls != 1 || len(st.byMsg) != 1 || len(rig.pub.snapshot()) != 2 {
		t.Fatal("rejected replay changed the persisted or published messages")
	}
}

func TestOversizedTextIsRejectedBeforeAllocating(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	env := textEnv("bob")
	env.Content = strings.Repeat("字", 4097)
	if _, err := send(t, rig.svc, env); status.Code(err) != codes.InvalidArgument || alloc.calls != 0 {
		t.Fatalf("oversized message = %v, allocations = %d", err, alloc.calls)
	}
}

func TestDirectMessagesCanAddressLegacyGroupLikeUID(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	env := textEnv("g:legacy")
	env.Direct = true
	if _, err := send(t, rig.svc, env); err != nil {
		t.Fatal(err)
	}
	res, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{
		ConvId: convID("alice", "g:legacy"), UserId: "g:legacy",
	})
	if err != nil || len(res.GetMessages()) != 1 || res.Messages[0].To != "g:legacy" || !res.Messages[0].Direct {
		t.Fatalf("legacy direct sync = %v, %v", res, err)
	}
}

// 并发重试竞态：查重落空后另一请求先插入，INSERT 撞 uk_conv_msg → 返回已有 seq。
func TestConcurrentSameMsgIDOneSeq(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())

	const n = 8
	seqs := make([]uint64, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			resp, err := send(t, rig.svc, textEnv("bob"))
			if err != nil {
				errs[i] = err
				return
			}
			seqs[i] = resp.Seq
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("send %d failed: %v", i, err)
		}
		if seqs[i] != seqs[0] {
			t.Fatalf("all retries must converge to one seq, got %v", seqs)
		}
	}
	// 只有一条消息落库 → 只有一轮扇出（双方各一份）
	if len(st.byMsg) != 1 || len(rig.pub.snapshot()) != 2 {
		t.Fatalf("one row one fanout round, got rows=%d pushes=%d", len(st.byMsg), len(rig.pub.snapshot()))
	}
}

func TestDedupQueryFailureFailsSend(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	st.getErr = errors.New("db down")
	rig := newTestRig(st, alloc)

	if _, err := send(t, rig.svc, textEnv("bob")); status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
	if alloc.calls != 0 || len(rig.pub.snapshot()) != 0 {
		t.Fatal("must not alloc or push when dedup query fails")
	}
}

func TestAllocFailureFailsSend(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	alloc.err = errors.New("redis down")
	rig := newTestRig(st, alloc)

	if _, err := send(t, rig.svc, textEnv("bob")); status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
	if len(st.byMsg) != 0 || len(rig.pub.snapshot()) != 0 {
		t.Fatal("must not persist or push when alloc fails")
	}
}

// 发号器回退：拒绝冲突、校正 Redis，并保留原 msg_id 供重试。
func TestSeqCollisionDefense(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)

	other := &imv1.Envelope{MsgId: "other", Type: imv1.MsgType_MSG_TYPE_TEXT, From: "alice", To: "bob", Content: "first"}
	if _, err := send(t, rig.svc, other); err != nil {
		t.Fatal(err)
	}
	pushesAfterFirst := len(rig.pub.snapshot())
	// 模拟发号器回退：再次发出 1
	alloc.mu.Lock()
	alloc.counter["p:alice:bob"] = 0
	alloc.mu.Unlock()

	env := textEnv("bob")
	if _, err := send(t, rig.svc, env); status.Code(err) != codes.Aborted || alloc.rebases != 1 {
		t.Fatalf("seq collision must be retryable and trigger a rebase, got %v and %d rebases", err, alloc.rebases)
	}
	if len(rig.pub.snapshot()) != pushesAfterFirst {
		t.Fatalf("colliding message must not be pushed, pushes=%d", len(rig.pub.snapshot()))
	}
	if resp, err := send(t, rig.svc, env); err != nil || resp.GetMsgId() != env.MsgId || resp.GetSeq() != 2 {
		t.Fatalf("replayed send after collision = %v, %v", resp, err)
	}
}

func seedMessages(t *testing.T, st *fakeStore, conv string, n int) {
	t.Helper()
	for i := 1; i <= n; i++ {
		sender := "alice"
		if i%2 == 0 {
			sender = "bob"
		}
		m := &store.Message{
			ConvID: conv, Seq: int64(i), MsgID: "m" + strconv.Itoa(i),
			Sender: sender, Content: "hi", CreatedAt: time.Now(),
		}
		if err := st.InsertMessage(context.Background(), m); err != nil {
			t.Fatal(err)
		}
	}
}

func TestSyncRejectsNonMember(t *testing.T) {
	rig := newTestRig(newFakeStore(), newFakeAlloc())
	for _, req := range []*imv1.SyncRequest{
		{ConvId: "p:alice:bob", UserId: "mallory"}, // 越权：不是会话成员
		{ConvId: "p:alice:bob"},                    // 缺身份
		{ConvId: "g:123", UserId: "alice"},         // 群不存在：CanRead=false → PermissionDenied
		{ConvId: "garbage", UserId: "alice"},
	} {
		_, err := rig.svc.Sync(context.Background(), req)
		if status.Code(err) != codes.PermissionDenied && status.Code(err) != codes.InvalidArgument {
			t.Fatalf("req %+v: want PermissionDenied/InvalidArgument, got %v", req, err)
		}
	}
}

func TestSyncPaginationAndHasMore(t *testing.T) {
	st := newFakeStore()
	seedMessages(t, st, "p:alice:bob", 6)
	rig := newTestRig(st, newFakeAlloc())

	r1, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "bob", Since: 0, Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(r1.Messages) != 3 || !r1.HasMore || r1.Messages[0].Seq != 1 || r1.Messages[2].Seq != 3 {
		t.Fatalf("page1 wrong: %+v", r1)
	}
	// 会话成员视角：alice 发的消息 To=bob，bob 发的消息 To=alice
	if r1.Messages[0].From != "alice" || r1.Messages[0].To != "bob" || r1.Messages[1].To != "alice" {
		t.Fatalf("envelope conversion wrong: %+v", r1.Messages)
	}

	r2, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "bob", Since: 3, Limit: 3})
	if err != nil {
		t.Fatal(err)
	}
	if len(r2.Messages) != 3 || r2.HasMore || r2.Messages[2].Seq != 6 {
		t.Fatalf("page2 wrong: %+v", r2)
	}

	r3, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "bob", Since: 6, Limit: 3})
	if err != nil || len(r3.Messages) != 0 || r3.HasMore {
		t.Fatalf("caught up: %+v err=%v", r3, err)
	}
}

func TestSyncPaginatesWithinWebSocketFrameLimit(t *testing.T) {
	const conv = "p:alice:bob"
	st := newFakeStore()
	content := strings.Repeat("🙂", 4096)
	for seq := int64(1); seq <= 5; seq++ {
		if err := st.InsertMessage(context.Background(), &store.Message{
			ConvID: conv, Seq: seq, MsgID: strconv.FormatInt(seq, 10),
			Sender: "alice", Content: content, CreatedAt: time.Unix(1, 0),
		}); err != nil {
			t.Fatal(err)
		}
	}
	rig := newTestRig(st, newFakeAlloc())
	req := &imv1.SyncRequest{ConvId: conv, UserId: "bob", Limit: 100}
	for _, page := range []struct {
		count   int
		hasMore bool
	}{{3, true}, {2, false}} {
		resp, err := rig.svc.Sync(context.Background(), req)
		if err != nil {
			t.Fatal(err)
		}
		frame, err := proto.Marshal(&imv1.Frame{Payload: &imv1.Frame_SyncResp{SyncResp: resp}})
		if err != nil {
			t.Fatal(err)
		}
		if len(frame) > 64<<10 {
			t.Fatalf("page after seq %d is %d bytes, exceeding the 64 KiB WebSocket frame limit", req.Since, len(frame))
		}
		if len(resp.Messages) != page.count || resp.HasMore != page.hasMore {
			t.Fatalf("page after seq %d has %d messages and has_more=%t, want %d and %t",
				req.Since, len(resp.Messages), resp.HasMore, page.count, page.hasMore)
		}
		for _, env := range resp.Messages {
			if env.Seq != req.Since+1 || env.Content != content {
				t.Fatalf("expected unchanged message for seq %d, got seq %d", req.Since+1, env.Seq)
			}
			req.Since = env.Seq
		}
	}
}

func TestSyncLimitClamped(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())

	if _, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "alice"}); err != nil {
		t.Fatal(err)
	}
	if st.lastLimit != defaultSyncLimit+1 {
		t.Fatalf("default limit: query limit=%d, want %d", st.lastLimit, defaultSyncLimit+1)
	}
	if _, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "alice", Limit: 99999}); err != nil {
		t.Fatal(err)
	}
	if st.lastLimit != maxSyncLimit+1 {
		t.Fatalf("clamped limit: query limit=%d, want %d", st.lastLimit, maxSyncLimit+1)
	}
}

func TestSyncQueryFailure(t *testing.T) {
	st := newFakeStore()
	st.listErr = errors.New("db down")
	rig := newTestRig(st, newFakeAlloc())
	_, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "p:alice:bob", UserId: "alice"})
	if status.Code(err) != codes.Internal {
		t.Fatalf("want Internal, got %v", err)
	}
}

func groupEnv(gid string) *imv1.Envelope {
	return &imv1.Envelope{MsgId: "m1", Type: imv1.MsgType_MSG_TYPE_TEXT, From: "alice", To: "g:" + gid, Content: "hi"}
}

// 群发送只落库一次，每个相关 Gateway 收到一份本机成员列表。
func TestSendGroupMessagePersistsOnceAndFansOutMembers(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	rig.groups.add("g1", "alice", "bob", "carol", "offline")
	rig.routes.byUID["bob"] = []string{"gw-1", "gw-2"}
	rig.routes.byUID["carol"] = []string{"gw-2"}
	rig.routes.byUID["outsider"] = []string{"gw-2"}

	resp, err := send(t, rig.svc, groupEnv("g1"))
	if err != nil {
		t.Fatal(err)
	}
	if resp.MsgId != "m1" || resp.Seq != 1 || !resp.Delivered {
		t.Fatalf("got %+v", resp)
	}
	if len(st.byMsg) != 1 || alloc.calls != 1 {
		t.Fatalf("exactly one row and one alloc, rows=%d allocs=%d", len(st.byMsg), alloc.calls)
	}
	m := st.byMsg["g:g1|m1"]
	if m == nil || m.ConvID != "g:g1" || m.Seq != 1 || m.Sender != "alice" {
		t.Fatalf("persisted message wrong: %+v", m)
	}
	calls := rig.pub.snapshot()
	if len(calls) != 2 {
		t.Fatalf("want one publish per gateway, got %+v", calls)
	}
	want := map[string]string{"gw-1": "alice,bob", "gw-2": "bob,carol"}
	for _, c := range calls {
		if expected, ok := want[c.gw]; !ok || c.uid != "" || c.members != expected {
			t.Fatalf("wrong gateway recipients: %+v", c)
		}
		delete(want, c.gw)
		if c.msgID != "m1" || c.seq != 1 || c.to != "g:g1" {
			t.Fatalf("pushed payload wrong: %+v", c)
		}
	}
}

func TestGroupDeliveryTracksSubscribedGateways(t *testing.T) {
	for _, tc := range []struct {
		name         string
		unsubscribed string
		delivered    bool
	}{
		{"one healthy gateway", "", true},
		{"remaining route is stale", "gw-2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rig := newTestRig(newFakeStore(), newFakeAlloc())
			rig.groups.add("g1", "alice", "bob")
			rig.routes.byUID["bob"] = []string{"gw-1", "gw-2"}
			rig.pub.failGW, rig.pub.unsubscribedGW = "gw-1", tc.unsubscribed
			resp, err := send(t, rig.svc, groupEnv("g1"))
			if err != nil || resp.GetSeq() != 1 || resp.GetDelivered() != tc.delivered {
				t.Fatalf("response=%v err=%v", resp, err)
			}
			if calls := rig.pub.snapshot(); len(calls) != 1 || calls[0].gw != "gw-2" || calls[0].members != "bob" {
				t.Fatalf("unexpected target after failed publish: %+v", calls)
			}
		})
	}
}

// 非成员/不存在的群：发送被拒，不领号不落库不推送。
func TestSendGroupNonMemberDenied(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	rig.groups.add("g1", "alice", "bob")

	cases := []struct {
		env  *imv1.Envelope
		code codes.Code
	}{
		{&imv1.Envelope{MsgId: "m1", Type: imv1.MsgType_MSG_TYPE_TEXT, From: "mallory", To: "g:g1", Content: "hi"}, codes.PermissionDenied},
		{groupEnv("ghost"), codes.NotFound},
	}
	for _, c := range cases {
		_, err := send(t, rig.svc, c.env)
		if status.Code(err) != c.code {
			t.Fatalf("env %+v: want %v, got %v", c.env, c.code, err)
		}
	}
	if alloc.calls != 0 || len(st.byMsg) != 0 || len(rig.pub.snapshot()) != 0 {
		t.Fatalf("denied send must not alloc/persist/push: allocs=%d rows=%d pushes=%d",
			alloc.calls, len(st.byMsg), len(rig.pub.snapshot()))
	}
}

// 解散群：发送返回 FailedPrecondition，不领号不落库。
func TestSendGroupDissolvedDenied(t *testing.T) {
	st, alloc := newFakeStore(), newFakeAlloc()
	rig := newTestRig(st, alloc)
	g := rig.groups.add("g1", "alice", "bob")
	g.dissolved = true

	_, err := send(t, rig.svc, groupEnv("g1"))
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("want FailedPrecondition, got %v", err)
	}
	if alloc.calls != 0 || len(st.byMsg) != 0 || len(rig.pub.snapshot()) != 0 {
		t.Fatalf("dissolved send must not alloc/persist/push: allocs=%d rows=%d pushes=%d",
			alloc.calls, len(st.byMsg), len(rig.pub.snapshot()))
	}
}

// 群推送整体失败：消息仍落库，seq 正常，delivered=false。
func TestSendGroupPushFailureStillPersists(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.groups.add("g1", "alice", "bob", "carol")
	rig.pub.err = errors.New("redis down")

	resp, err := send(t, rig.svc, groupEnv("g1"))
	if err != nil {
		t.Fatalf("push channel failure must not fail the group send: %v", err)
	}
	if resp.Delivered || resp.Seq != 1 || st.byMsg["g:g1|m1"] == nil {
		t.Fatalf("message must be persisted despite push failure, resp=%+v", resp)
	}
}

// 成员列表查询失败：只降级推送，不失败发送——真相已落库，SYNC 兜底。
func TestSendGroupMemberQueryFailureStillPersists(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.groups.add("g1", "alice", "bob")
	rig.groups.membersErr = errors.New("db down")

	resp, err := send(t, rig.svc, groupEnv("g1"))
	if err != nil {
		t.Fatalf("member lookup failure must not fail the group send: %v", err)
	}
	if resp.Delivered || resp.Seq != 1 || st.byMsg["g:g1|m1"] == nil {
		t.Fatalf("persisted despite member lookup failure, resp=%+v", resp)
	}
	if len(rig.pub.snapshot()) != 0 {
		t.Fatal("no publish possible when member lookup fails")
	}
}

// 新成员 since=0 拉全量历史（读扩散时间线：入群即可读全部）。
func TestSyncGroupMemberReadsHistory(t *testing.T) {
	st := newFakeStore()
	seedMessages(t, st, "g:g1", 5)
	rig := newTestRig(st, newFakeAlloc())
	rig.groups.add("g1", "alice", "bob", "carol") // carol 是新成员，历史消息与她无关也可读

	r, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "g:g1", UserId: "carol", Since: 0})
	if err != nil {
		t.Fatal(err)
	}
	if r.ConvId != "g:g1" || len(r.Messages) != 5 || r.HasMore {
		t.Fatalf("new member must read full history: %+v", r)
	}
	for i, m := range r.Messages {
		if m.Seq != uint64(i+1) || m.To != "g:g1" {
			t.Fatalf("history envelope wrong: %+v", m)
		}
	}
}

// 非成员/被踢/退群者一律 PermissionDenied。
func TestSyncGroupNonMemberDenied(t *testing.T) {
	st := newFakeStore()
	seedMessages(t, st, "g:g1", 3)
	rig := newTestRig(st, newFakeAlloc())
	g := rig.groups.add("g1", "alice", "bob", "kicked", "leaver")
	delete(g.members, "kicked") // 被踢
	delete(g.members, "leaver") // 退群

	for _, uid := range []string{"mallory", "kicked", "leaver"} {
		_, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "g:g1", UserId: uid})
		if status.Code(err) != codes.PermissionDenied {
			t.Fatalf("uid %s: want PermissionDenied, got %v", uid, err)
		}
	}
}

// 解散不阻断读历史：原成员仍可 SYNC。
func TestSyncGroupDissolvedMemberAllowed(t *testing.T) {
	st := newFakeStore()
	seedMessages(t, st, "g:g1", 3)
	rig := newTestRig(st, newFakeAlloc())
	g := rig.groups.add("g1", "alice", "bob")
	g.dissolved = true

	r, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "g:g1", UserId: "alice"})
	if err != nil {
		t.Fatalf("dissolved group must remain readable for members: %v", err)
	}
	if len(r.Messages) != 3 {
		t.Fatalf("want full history, got %+v", r)
	}
}

// 群会话的 Envelope.To 恒为 conv_id（g:<id>），发送扇出与 SYNC 响应皆然。
func TestGroupEnvelopeToIsConvID(t *testing.T) {
	st := newFakeStore()
	rig := newTestRig(st, newFakeAlloc())
	rig.groups.add("g1", "alice", "bob")

	if _, err := send(t, rig.svc, groupEnv("g1")); err != nil {
		t.Fatal(err)
	}
	calls := rig.pub.snapshot()
	if len(calls) == 0 {
		t.Fatal("expected fanout publishes")
	}
	for _, c := range calls {
		if c.to != "g:g1" {
			t.Fatalf("push envelope To must be conv id, got %+v", c)
		}
	}

	r, err := rig.svc.Sync(context.Background(), &imv1.SyncRequest{ConvId: "g:g1", UserId: "bob"})
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Messages) != 1 {
		t.Fatalf("want 1 message, got %+v", r)
	}
	for _, m := range r.Messages {
		if m.To != "g:g1" {
			t.Fatalf("sync envelope To must be conv id, got %+v", m)
		}
	}
}
