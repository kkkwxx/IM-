package group

import (
	"context"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"im/internal/store"
)

// fakeGroupStore 内存版群存储，语义对齐 store.Store 的群方法：
// 哨兵错误、去重、owner 校验、解散后变更拒绝、成员保留（历史可查）。
type fakeGroupStore struct {
	mu      sync.Mutex
	users   map[string]bool
	groups  map[string]*store.Group
	members map[string]map[string]bool // groupID -> uid 集合
}

func newFakeGroupStore(users ...string) *fakeGroupStore {
	f := &fakeGroupStore{
		users:   map[string]bool{},
		groups:  map[string]*store.Group{},
		members: map[string]map[string]bool{},
	}
	for _, u := range users {
		f.users[u] = true
	}
	return f
}

func (f *fakeGroupStore) CreateGroup(ctx context.Context, id, name, ownerUID string, memberUIDs []string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	seen := map[string]bool{ownerUID: true}
	members := make([]string, 0, len(memberUIDs))
	for _, uid := range memberUIDs {
		if seen[uid] {
			continue
		}
		seen[uid] = true
		members = append(members, uid)
	}
	uids := append([]string{ownerUID}, members...)
	for _, uid := range uids {
		if !f.users[uid] {
			return store.ErrUserNotFound
		}
	}
	if len(uids) > 500 {
		return store.ErrGroupFull
	}
	now := time.Now()
	f.groups[id] = &store.Group{ID: id, Name: name, OwnerUID: ownerUID, Status: store.GroupActive, CreatedAt: now, UpdatedAt: now}
	set := map[string]bool{}
	for _, uid := range uids {
		set[uid] = true
	}
	f.members[id] = set
	return nil
}

func (f *fakeGroupStore) GetGroup(ctx context.Context, id string) (*store.Group, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.groups[id]
	if g == nil {
		return nil, nil
	}
	cp := *g
	return &cp, nil
}

func (f *fakeGroupStore) ListGroupsByMember(ctx context.Context, uid string) ([]store.Group, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var gs []store.Group
	for id, set := range f.members {
		if set[uid] {
			gs = append(gs, *f.groups[id])
		}
	}
	sort.Slice(gs, func(i, j int) bool {
		if gs[i].CreatedAt.Equal(gs[j].CreatedAt) {
			return gs[i].ID < gs[j].ID
		}
		return gs[i].CreatedAt.After(gs[j].CreatedAt)
	})
	return gs, nil
}

func (f *fakeGroupStore) ListGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var uids []string
	for uid := range f.members[groupID] {
		uids = append(uids, uid)
	}
	sort.Strings(uids)
	return uids, nil
}

func (f *fakeGroupStore) IsGroupMember(ctx context.Context, groupID, uid string) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.members[groupID][uid], nil
}

// lockActive 调用方已持有 mu。
func (f *fakeGroupStore) lockActive(groupID string) (*store.Group, error) {
	g := f.groups[groupID]
	if g == nil {
		return nil, store.ErrGroupNotFound
	}
	if g.Status == store.GroupDissolved {
		return nil, store.ErrGroupDissolved
	}
	return g, nil
}

func (f *fakeGroupStore) RenameGroup(ctx context.Context, groupID, ownerUID, name string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, err := f.lockActive(groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return store.ErrNotGroupOwner
	}
	g.Name = name
	g.UpdatedAt = time.Now()
	return nil
}

func (f *fakeGroupStore) AddGroupMembers(ctx context.Context, groupID, ownerUID string, uids []string) (int, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, err := f.lockActive(groupID)
	if err != nil {
		return 0, err
	}
	if g.OwnerUID != ownerUID {
		return 0, store.ErrNotGroupOwner
	}
	set := f.members[groupID]
	toAdd := make([]string, 0, len(uids))
	seen := map[string]bool{}
	for _, uid := range uids {
		if set[uid] || seen[uid] {
			continue
		}
		seen[uid] = true
		toAdd = append(toAdd, uid)
	}
	for _, uid := range toAdd {
		if !f.users[uid] {
			return 0, store.ErrUserNotFound
		}
	}
	if len(set)+len(toAdd) > 500 {
		return 0, store.ErrGroupFull
	}
	for _, uid := range toAdd {
		set[uid] = true
	}
	return len(toAdd), nil
}

func (f *fakeGroupStore) RemoveGroupMember(ctx context.Context, groupID, ownerUID, targetUID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, err := f.lockActive(groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return store.ErrNotGroupOwner
	}
	if targetUID == g.OwnerUID {
		return store.ErrOwnerCannotLeave
	}
	return f.removeMember(groupID, targetUID)
}

func (f *fakeGroupStore) LeaveGroup(ctx context.Context, groupID, uid string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, err := f.lockActive(groupID)
	if err != nil {
		return err
	}
	if uid == g.OwnerUID {
		return store.ErrOwnerCannotLeave
	}
	return f.removeMember(groupID, uid)
}

// removeMember 调用方已持有 mu 且已锁 active 群。
func (f *fakeGroupStore) removeMember(groupID, uid string) error {
	if !f.members[groupID][uid] {
		return store.ErrNotGroupMember
	}
	delete(f.members[groupID], uid)
	return nil
}

func (f *fakeGroupStore) DisbandGroup(ctx context.Context, groupID, ownerUID string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	g, err := f.lockActive(groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return store.ErrNotGroupOwner
	}
	now := time.Now()
	g.Status = store.GroupDissolved
	g.DissolvedAt = &now
	g.UpdatedAt = now
	return nil
}

func TestCreateGenerates16HexIDAndValidatesName(t *testing.T) {
	ctx := context.Background()
	f := newFakeGroupStore("alice", "bob")
	svc := NewService(f)

	g, err := svc.Create(ctx, "alice", "  dev team  ", []string{"bob", "alice", "bob"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if len(g.ID) != 16 {
		t.Fatalf("ID length = %d, want 16 (id=%q)", len(g.ID), g.ID)
	}
	if _, err := hex.DecodeString(g.ID); err != nil {
		t.Fatalf("ID %q not hex: %v", g.ID, err)
	}
	if g.Name != "dev team" {
		t.Fatalf("Name = %q, want trimmed %q", g.Name, "dev team")
	}
	if g.OwnerUID != "alice" || g.Status != store.GroupActive {
		t.Fatalf("owner/status = %q/%d, want alice/active", g.OwnerUID, g.Status)
	}
	// owner 去重后只出现一次
	uids, err := svc.MemberUIDs(ctx, g.ID)
	if err != nil {
		t.Fatalf("MemberUIDs: %v", err)
	}
	if strings.Join(uids, ",") != "alice,bob" {
		t.Fatalf("members = %v, want [alice bob]", uids)
	}

	// 两次创建 ID 不同（随机性）
	g2, err := svc.Create(ctx, "alice", "another", nil)
	if err != nil {
		t.Fatalf("Create second: %v", err)
	}
	if g2.ID == g.ID {
		t.Fatalf("IDs collide: %q", g.ID)
	}

	// 名称校验：trim 后按 rune 数 1~64
	for _, name := range []string{"", "   ", strings.Repeat("群", 65)} {
		if _, err := svc.Create(ctx, "alice", name, nil); !errors.Is(err, ErrInvalidName) {
			t.Fatalf("Create(%q) err = %v, want ErrInvalidName", name, err)
		}
	}
	if _, err := svc.Create(ctx, "alice", strings.Repeat("群", 64), nil); err != nil {
		t.Fatalf("Create 64-rune name: %v", err)
	}
}

func TestGroupGetNonMemberHidden(t *testing.T) {
	ctx := context.Background()
	f := newFakeGroupStore("alice", "bob", "carol")
	svc := NewService(f)
	g, err := svc.Create(ctx, "alice", "team", []string{"bob"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// 非成员与不存在的群返回同一错误，不泄露群存在
	if _, err := svc.Get(ctx, g.ID, "carol"); !errors.Is(err, store.ErrGroupNotFound) {
		t.Fatalf("Get non-member err = %v, want ErrGroupNotFound", err)
	}
	if _, err := svc.Members(ctx, g.ID, "carol"); !errors.Is(err, store.ErrGroupNotFound) {
		t.Fatalf("Members non-member err = %v, want ErrGroupNotFound", err)
	}
	if _, err := svc.Get(ctx, "nope", "carol"); !errors.Is(err, store.ErrGroupNotFound) {
		t.Fatalf("Get missing err = %v, want ErrGroupNotFound", err)
	}

	// 成员正常可见
	got, err := svc.Get(ctx, g.ID, "bob")
	if err != nil || got.ID != g.ID {
		t.Fatalf("Get member = %v, %v", got, err)
	}
	uids, err := svc.Members(ctx, g.ID, "bob")
	if err != nil || strings.Join(uids, ",") != "alice,bob" {
		t.Fatalf("Members member = %v, %v", uids, err)
	}
}

func TestAuthorizeSend(t *testing.T) {
	ctx := context.Background()
	f := newFakeGroupStore("alice", "bob", "carol")
	svc := NewService(f)
	g, err := svc.Create(ctx, "alice", "team", []string{"bob"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := svc.AuthorizeSend(ctx, g.ID, "bob"); err != nil {
		t.Fatalf("AuthorizeSend active member: %v", err)
	}
	if err := svc.AuthorizeSend(ctx, g.ID, "carol"); !errors.Is(err, store.ErrNotGroupMember) {
		t.Fatalf("AuthorizeSend non-member err = %v, want ErrNotGroupMember", err)
	}
	if err := svc.AuthorizeSend(ctx, "nope", "alice"); !errors.Is(err, store.ErrGroupNotFound) {
		t.Fatalf("AuthorizeSend missing err = %v, want ErrGroupNotFound", err)
	}

	if err := svc.Disband(ctx, g.ID, "alice"); err != nil {
		t.Fatalf("Disband: %v", err)
	}
	if err := svc.AuthorizeSend(ctx, g.ID, "bob"); !errors.Is(err, store.ErrGroupDissolved) {
		t.Fatalf("AuthorizeSend dissolved err = %v, want ErrGroupDissolved", err)
	}
	// 顺序钉死：群存在 → active → 成员。解散群上的非成员也先撞 dissolved。
	if err := svc.AuthorizeSend(ctx, g.ID, "carol"); !errors.Is(err, store.ErrGroupDissolved) {
		t.Fatalf("AuthorizeSend dissolved non-member err = %v, want ErrGroupDissolved", err)
	}
}

func TestCanReadDissolvedMember(t *testing.T) {
	ctx := context.Background()
	f := newFakeGroupStore("alice", "bob", "carol", "dave")
	svc := NewService(f)
	g, err := svc.Create(ctx, "alice", "team", []string{"bob", "carol", "dave"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	if err := svc.Kick(ctx, g.ID, "alice", "carol"); err != nil {
		t.Fatalf("Kick: %v", err)
	}
	if err := svc.Leave(ctx, g.ID, "bob"); err != nil {
		t.Fatalf("Leave: %v", err)
	}
	if ok, err := svc.CanRead(ctx, g.ID, "carol"); err != nil || ok {
		t.Fatalf("CanRead kicked = %v, %v, want false", ok, err)
	}
	if ok, err := svc.CanRead(ctx, g.ID, "bob"); err != nil || ok {
		t.Fatalf("CanRead left = %v, %v, want false", ok, err)
	}

	if err := svc.Disband(ctx, g.ID, "alice"); err != nil {
		t.Fatalf("Disband: %v", err)
	}
	// 解散不阻断读：留下的成员仍可读历史
	if ok, err := svc.CanRead(ctx, g.ID, "dave"); err != nil || !ok {
		t.Fatalf("CanRead dissolved member = %v, %v, want true", ok, err)
	}
	if ok, err := svc.CanRead(ctx, g.ID, "alice"); err != nil || !ok {
		t.Fatalf("CanRead dissolved owner = %v, %v, want true", ok, err)
	}
	// 解散前已退群/被踢的仍不可读
	if ok, err := svc.CanRead(ctx, g.ID, "bob"); err != nil || ok {
		t.Fatalf("CanRead dissolved ex-member = %v, %v, want false", ok, err)
	}
}

func TestMemberUIDs(t *testing.T) {
	ctx := context.Background()
	f := newFakeGroupStore("alice", "bob", "carol")
	svc := NewService(f)
	g, err := svc.Create(ctx, "alice", "team", []string{"carol", "bob"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	uids, err := svc.MemberUIDs(ctx, g.ID)
	if err != nil {
		t.Fatalf("MemberUIDs: %v", err)
	}
	if strings.Join(uids, ",") != "alice,bob,carol" {
		t.Fatalf("MemberUIDs = %v, want [alice bob carol]", uids)
	}

	if err := svc.Kick(ctx, g.ID, "alice", "bob"); err != nil {
		t.Fatalf("Kick: %v", err)
	}
	uids, err = svc.MemberUIDs(ctx, g.ID)
	if err != nil {
		t.Fatalf("MemberUIDs after kick: %v", err)
	}
	if strings.Join(uids, ",") != "alice,carol" {
		t.Fatalf("MemberUIDs after kick = %v, want [alice carol]", uids)
	}
}

func (f *fakeGroupStore) GroupSendState(_ context.Context, id, uid string) (int8, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	g := f.groups[id]
	if g == nil {
		return 0, false, store.ErrGroupNotFound
	}
	return g.Status, f.members[id][uid], nil
}
