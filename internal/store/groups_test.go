package store

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"os"
	"reflect"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// 集成测试需要真实 MySQL：IM_TEST_MYSQL_DSN 未设置则 skip。
// 隔离策略：每测试独占 gt_<TestName>_ 前缀用户 + 随机 16 位 hex groupID，
// t.Cleanup 精确删除本测试创建的 group_members/groups/messages/users；禁止 TRUNCATE。
type groupEnv struct {
	t      *testing.T
	s      *Store
	prefix string
}

func newGroupEnv(t *testing.T) *groupEnv {
	t.Helper()
	dsn := os.Getenv("IM_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("IM_TEST_MYSQL_DSN not set, skipping integration test")
	}
	s, err := Open(context.Background(), dsn)
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	// users.username 为 VARCHAR(32)：超长测试名截断，保留 5 字符给后缀，
	// 保证 gt_<TestName>_ 前缀 + 后缀不越界（截断后各测试前缀仍互不相同）。
	name := t.Name()
	if maxName := 32 - len("gt_") - 1 - 5; len(name) > maxName {
		name = name[:maxName]
	}
	return &groupEnv{t: t, s: s, prefix: "gt_" + name + "_"}
}

// user 创建本测试独占用户并注册精确清理。
func (e *groupEnv) user(suffix string) string {
	e.t.Helper()
	uid := e.prefix + suffix
	clean := func() { e.s.DB().Exec("DELETE FROM users WHERE username = ?", uid) }
	clean()
	if err := e.s.CreateUser(context.Background(), uid, "hash"); err != nil {
		e.t.Fatalf("create user %s: %v", uid, err)
	}
	e.t.Cleanup(clean)
	return uid
}

// groupID 生成 16 位 hex 随机会话 ID，并注册精确清理（含 g:<id> 时间线消息）。
func (e *groupEnv) groupID() string {
	e.t.Helper()
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		e.t.Fatalf("rand: %v", err)
	}
	id := hex.EncodeToString(b[:])
	clean := func() {
		db := e.s.DB()
		db.Exec("DELETE FROM group_members WHERE group_id = ?", id)
		db.Exec("DELETE FROM `groups` WHERE id = ?", id)
		db.Exec("DELETE FROM messages WHERE conv_id = ?", "g:"+id)
	}
	clean()
	e.t.Cleanup(clean)
	return id
}

func TestCreateGroupAndGet(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	alice := e.user("alice")
	bob := e.user("bob")
	carol := e.user("carol")
	gid := e.groupID()

	if err := e.s.CreateGroup(ctx, gid, "gopher club", alice, []string{bob, carol}); err != nil {
		t.Fatal(err)
	}
	g, err := e.s.GetGroup(ctx, gid)
	if err != nil || g == nil {
		t.Fatalf("get: %+v err=%v", g, err)
	}
	if g.ID != gid || g.Name != "gopher club" || g.OwnerUID != alice || g.Status != GroupActive {
		t.Fatalf("group fields: %+v", g)
	}
	// owner 自动成为成员
	members, err := e.s.ListGroupMembers(ctx, gid)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{alice, bob, carol}
	sort.Strings(want)
	if !reflect.DeepEqual(members, want) {
		t.Fatalf("members=%v want %v", members, want)
	}
	// 未找到返回 (nil, nil)
	if g, err := e.s.GetGroup(ctx, e.groupID()); err != nil || g != nil {
		t.Fatalf("ghost group: want (nil,nil), got (%+v,%v)", g, err)
	}
}

func TestGroupMembershipUsesRegisteredUIDs(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner, member, invited := e.user("owner"), e.user("mem"), e.user("inv")
	g := e.groupID()
	if err := e.s.CreateGroup(ctx, g, "canonical", owner, []string{strings.ToUpper(member), member}); err != nil {
		t.Fatal(err)
	}
	if n, err := e.s.AddGroupMembers(ctx, g, owner, []string{strings.ToUpper(invited), invited}); err != nil || n != 1 {
		t.Fatalf("invite = %d, %v, want one addition", n, err)
	}
	if err := e.s.RemoveGroupMember(ctx, g, owner, strings.ToUpper(owner)); err != ErrOwnerCannotLeave {
		t.Fatalf("owner alias removal = %v", err)
	}
	got, err := e.s.ListGroupMembers(ctx, g)
	want := []string{owner, member, invited}
	sort.Strings(want)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("members = %v, %v, want %v", got, err, want)
	}
}

func TestCreateGroupDeduplicatesAndRemovesOwner(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	a := e.user("a")
	b := e.user("b")
	gid := e.groupID()

	// members 含重复 uid 和 owner 本人
	if err := e.s.CreateGroup(ctx, gid, "dup", owner, []string{b, b, owner, a, a, owner}); err != nil {
		t.Fatal(err)
	}
	members, err := e.s.ListGroupMembers(ctx, gid)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{a, b, owner} // 无重复，owner 只出现一次
	if !reflect.DeepEqual(members, want) {
		t.Fatalf("members=%v want %v", members, want)
	}
}

func TestCreateGroupUnknownUserAtomic(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	a := e.user("a")
	ghost := e.prefix + "ghost" // 不创建该用户
	gid := e.groupID()

	err := e.s.CreateGroup(ctx, gid, "atomic", owner, []string{a, ghost})
	if err != ErrUserNotFound {
		t.Fatalf("want ErrUserNotFound, got %v", err)
	}
	// 事务回滚：groups/group_members 均无残留
	if g, err := e.s.GetGroup(ctx, gid); err != nil || g != nil {
		t.Fatalf("groups residue: want (nil,nil), got (%+v,%v)", g, err)
	}
	var n int
	if err := e.s.DB().GetContext(ctx, &n,
		`SELECT COUNT(*) FROM group_members WHERE group_id = ?`, gid); err != nil || n != 0 {
		t.Fatalf("group_members residue: n=%d err=%v", n, err)
	}
}

func TestListGroupsByMember(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	u1 := e.user("u1")
	u2 := e.user("u2")
	g1, g2, g3 := e.groupID(), e.groupID(), e.groupID()

	if err := e.s.CreateGroup(ctx, g1, "first", u1, []string{u2}); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond) // DATETIME(3) 毫秒精度，确保 created_at 严格递增
	if err := e.s.CreateGroup(ctx, g2, "second", u2, nil); err != nil {
		t.Fatal(err)
	}
	time.Sleep(5 * time.Millisecond)
	if err := e.s.CreateGroup(ctx, g3, "third", u2, nil); err != nil {
		t.Fatal(err)
	}

	// u1 只看到自己加入的 g1
	got, err := e.s.ListGroupsByMember(ctx, u1)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].ID != g1 {
		t.Fatalf("u1 should only see g1: %+v", got)
	}
	// u2 看到全部三个，按 created_at 倒序
	got, err = e.s.ListGroupsByMember(ctx, u2)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0].ID != g3 || got[1].ID != g2 || got[2].ID != g1 {
		t.Fatalf("u2 want [g3 g2 g1] by created_at DESC: %+v", got)
	}
}

func TestListGroupMembersSorted(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	c := e.user("c")
	a := e.user("a")
	b := e.user("b")
	owner := e.user("o")
	gid := e.groupID()

	// 故意乱序传入
	if err := e.s.CreateGroup(ctx, gid, "sorted", owner, []string{c, a, b}); err != nil {
		t.Fatal(err)
	}
	members, err := e.s.ListGroupMembers(ctx, gid)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{a, b, c, owner} // uid 升序
	if !reflect.DeepEqual(members, want) {
		t.Fatalf("members=%v want %v", members, want)
	}
}

func TestIsGroupMember(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	m := e.user("m")
	outsider := e.user("x")
	gid := e.groupID()

	if err := e.s.CreateGroup(ctx, gid, "ism", owner, []string{m}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		uid  string
		want bool
	}{
		{m, true},
		{owner, true},
		{outsider, false},
	} {
		got, err := e.s.IsGroupMember(ctx, gid, tc.uid)
		if err != nil || got != tc.want {
			t.Fatalf("IsGroupMember(%s)=(%v,%v), want %v", tc.uid, got, err, tc.want)
		}
	}
}

func TestCreateGroupCap500(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("own")
	uids := make([]string, 500)
	for i := range uids {
		uids[i] = e.user(fmt.Sprintf("u%03d", i))
	}

	// owner + 500 = 501 超上限，整批拒绝且无残留
	gidFull := e.groupID()
	if err := e.s.CreateGroup(ctx, gidFull, "full", owner, uids); err != ErrGroupFull {
		t.Fatalf("want ErrGroupFull, got %v", err)
	}
	if g, err := e.s.GetGroup(ctx, gidFull); err != nil || g != nil {
		t.Fatalf("full group residue: want (nil,nil), got (%+v,%v)", g, err)
	}
	// owner + 499 = 500 恰好达上限，成功
	gidOK := e.groupID()
	if err := e.s.CreateGroup(ctx, gidOK, "ok", owner, uids[:499]); err != nil {
		t.Fatal(err)
	}
	members, err := e.s.ListGroupMembers(ctx, gidOK)
	if err != nil || len(members) != 500 {
		t.Fatalf("want 500 members, got %d err=%v", len(members), err)
	}
}

// memberCount 读取群成员数，失败即 Fatal。
func (e *groupEnv) memberCount(gid string) int {
	e.t.Helper()
	ms, err := e.s.ListGroupMembers(context.Background(), gid)
	if err != nil {
		e.t.Fatalf("list members: %v", err)
	}
	return len(ms)
}

func TestRenameGroupOwnerOnlyAndActive(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "old name", owner, []string{bob}); err != nil {
		t.Fatal(err)
	}

	// 非 owner 改名拒绝，名字不变
	if err := e.s.RenameGroup(ctx, gid, bob, "hacked"); err != ErrNotGroupOwner {
		t.Fatalf("non-owner rename: want ErrNotGroupOwner, got %v", err)
	}
	if g, err := e.s.GetGroup(ctx, gid); err != nil || g.Name != "old name" {
		t.Fatalf("name changed by non-owner: %+v err=%v", g, err)
	}
	// owner 改名成功
	if err := e.s.RenameGroup(ctx, gid, owner, "new name"); err != nil {
		t.Fatalf("owner rename: %v", err)
	}
	g, err := e.s.GetGroup(ctx, gid)
	if err != nil || g == nil || g.Name != "new name" {
		t.Fatalf("want renamed group, got %+v err=%v", g, err)
	}
	// 群不存在
	if err := e.s.RenameGroup(ctx, e.groupID(), owner, "x"); err != ErrGroupNotFound {
		t.Fatalf("ghost rename: want ErrGroupNotFound, got %v", err)
	}
}

func TestAddGroupMembersDedupAndAddedCount(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	carol := e.user("c")
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "dedup", owner, []string{bob}); err != nil {
		t.Fatal(err)
	}

	// 重复邀请已在群的 bob/owner、批内重复的 carol：只实际新增 carol
	added, err := e.s.AddGroupMembers(ctx, gid, owner, []string{bob, carol, carol, owner})
	if err != nil || added != 1 {
		t.Fatalf("want (1,nil), got (%d,%v)", added, err)
	}
	if n := e.memberCount(gid); n != 3 {
		t.Fatalf("want 3 members, got %d", n)
	}
	// 全部已是成员：新增 0，不报错
	added, err = e.s.AddGroupMembers(ctx, gid, owner, []string{bob, carol})
	if err != nil || added != 0 {
		t.Fatalf("re-invite: want (0,nil), got (%d,%v)", added, err)
	}
	// 非 owner 邀请拒绝
	if _, err := e.s.AddGroupMembers(ctx, gid, bob, []string{carol}); err != ErrNotGroupOwner {
		t.Fatalf("non-owner invite: want ErrNotGroupOwner, got %v", err)
	}
}

func TestAddGroupMembersUnknownUserAtomic(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	ghost := e.prefix + "ghost" // 不创建该用户
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "atomic", owner, nil); err != nil {
		t.Fatal(err)
	}

	added, err := e.s.AddGroupMembers(ctx, gid, owner, []string{bob, ghost})
	if err != ErrUserNotFound {
		t.Fatalf("want ErrUserNotFound, got (%d,%v)", added, err)
	}
	// 整批失败：bob 也不能被加进来
	if n := e.memberCount(gid); n != 1 {
		t.Fatalf("want 1 member (owner only), got %d", n)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, bob); err != nil || ok {
		t.Fatalf("bob should not be member: ok=%v err=%v", ok, err)
	}
}

func TestAddGroupMembersCap500(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("own")
	uids := make([]string, 500)
	for i := range uids {
		uids[i] = e.user(fmt.Sprintf("u%03d", i))
	}
	gid := e.groupID()
	// owner + 498 = 499 人
	if err := e.s.CreateGroup(ctx, gid, "cap", owner, uids[:498]); err != nil {
		t.Fatal(err)
	}

	// 499 + 1 = 500 恰好达上限，成功
	added, err := e.s.AddGroupMembers(ctx, gid, owner, []string{uids[498]})
	if err != nil || added != 1 {
		t.Fatalf("fill to 500: want (1,nil), got (%d,%v)", added, err)
	}
	// 500 + 1 = 501 超上限，拒绝且人数不变
	if _, err := e.s.AddGroupMembers(ctx, gid, owner, []string{uids[499]}); err != ErrGroupFull {
		t.Fatalf("want ErrGroupFull, got %v", err)
	}
	if n := e.memberCount(gid); n != 500 {
		t.Fatalf("want 500 members after reject, got %d", n)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, uids[499]); err != nil || ok {
		t.Fatalf("rejected user should not be member: ok=%v err=%v", ok, err)
	}
}

func TestConcurrentInviteRespectsCap(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("own")
	uids := make([]string, 498)
	for i := range uids {
		uids[i] = e.user(fmt.Sprintf("u%03d", i))
	}
	i1, i2 := e.user("i1"), e.user("i2")
	gid := e.groupID()
	// owner + 498 = 499 人，只剩 1 个名额
	if err := e.s.CreateGroup(ctx, gid, "race", owner, uids); err != nil {
		t.Fatal(err)
	}

	start := make(chan struct{})
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, uid := range []string{i1, i2} {
		wg.Add(1)
		go func(uid string) {
			defer wg.Done()
			<-start // 齐射，最大化竞争窗口
			_, err := e.s.AddGroupMembers(ctx, gid, owner, []string{uid})
			errs <- err
		}(uid)
	}
	close(start)
	wg.Wait()
	close(errs)

	var ok, full int
	for err := range errs {
		switch err {
		case nil:
			ok++
		case ErrGroupFull:
			full++
		default:
			t.Fatalf("unexpected invite error: %v", err)
		}
	}
	if ok != 1 || full != 1 {
		t.Fatalf("want exactly 1 success + 1 ErrGroupFull, got ok=%d full=%d", ok, full)
	}
	if n := e.memberCount(gid); n != 500 {
		t.Fatalf("want exactly 500 members, got %d", n)
	}
}

func TestRemoveGroupMemberOwnerOnly(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	carol := e.user("c")
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "kick", owner, []string{bob, carol}); err != nil {
		t.Fatal(err)
	}

	// 非 owner 踢人拒绝
	if err := e.s.RemoveGroupMember(ctx, gid, bob, carol); err != ErrNotGroupOwner {
		t.Fatalf("non-owner kick: want ErrNotGroupOwner, got %v", err)
	}
	// owner 不能踢自己
	if err := e.s.RemoveGroupMember(ctx, gid, owner, owner); err != ErrOwnerCannotLeave {
		t.Fatalf("kick owner: want ErrOwnerCannotLeave, got %v", err)
	}
	// 踢非成员返回 ErrNotGroupMember
	outsider := e.user("x")
	if err := e.s.RemoveGroupMember(ctx, gid, owner, outsider); err != ErrNotGroupMember {
		t.Fatalf("kick non-member: want ErrNotGroupMember, got %v", err)
	}
	// owner 踢普通成员成功
	if err := e.s.RemoveGroupMember(ctx, gid, owner, carol); err != nil {
		t.Fatalf("owner kick carol: %v", err)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, carol); err != nil || ok {
		t.Fatalf("carol should be removed: ok=%v err=%v", ok, err)
	}
	if n := e.memberCount(gid); n != 2 {
		t.Fatalf("want 2 members left, got %d", n)
	}
}

func TestLeaveGroupOwnerCannot(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "leave", owner, []string{bob}); err != nil {
		t.Fatal(err)
	}

	// 普通成员退群成功
	if err := e.s.LeaveGroup(ctx, gid, bob); err != nil {
		t.Fatalf("bob leave: %v", err)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, bob); err != nil || ok {
		t.Fatalf("bob should have left: ok=%v err=%v", ok, err)
	}
	if n := e.memberCount(gid); n != 1 {
		t.Fatalf("want 1 member left, got %d", n)
	}
	// owner 不能退群
	if err := e.s.LeaveGroup(ctx, gid, owner); err != ErrOwnerCannotLeave {
		t.Fatalf("owner leave: want ErrOwnerCannotLeave, got %v", err)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, owner); err != nil || !ok {
		t.Fatalf("owner must stay: ok=%v err=%v", ok, err)
	}
	// 非成员退群返回 ErrNotGroupMember
	if err := e.s.LeaveGroup(ctx, gid, bob); err != ErrNotGroupMember {
		t.Fatalf("non-member leave: want ErrNotGroupMember, got %v", err)
	}
}

func TestDisbandGroupKeepsMembersAndBlocksMutations(t *testing.T) {
	e := newGroupEnv(t)
	ctx := context.Background()
	owner := e.user("o")
	bob := e.user("b")
	carol := e.user("c")
	outsider := e.user("x")
	gid := e.groupID()
	if err := e.s.CreateGroup(ctx, gid, "disband", owner, []string{bob}); err != nil {
		t.Fatal(err)
	}

	// 非 owner 解散拒绝
	if err := e.s.DisbandGroup(ctx, gid, bob); err != ErrNotGroupOwner {
		t.Fatalf("non-owner disband: want ErrNotGroupOwner, got %v", err)
	}
	// owner 解散成功：status=dissolved、dissolved_at 非空
	if err := e.s.DisbandGroup(ctx, gid, owner); err != nil {
		t.Fatalf("disband: %v", err)
	}
	g, err := e.s.GetGroup(ctx, gid)
	if err != nil || g == nil {
		t.Fatalf("get disbanded: %+v err=%v", g, err)
	}
	if g.Status != GroupDissolved || g.DissolvedAt == nil {
		t.Fatalf("want dissolved with timestamp, got %+v", g)
	}
	// 成员行保留，IsGroupMember 仍 true
	if n := e.memberCount(gid); n != 2 {
		t.Fatalf("members must be kept, got %d", n)
	}
	if ok, err := e.s.IsGroupMember(ctx, gid, bob); err != nil || !ok {
		t.Fatalf("bob membership must persist: ok=%v err=%v", ok, err)
	}
	// 解散后所有变更操作一律 ErrGroupDissolved
	if err := e.s.RenameGroup(ctx, gid, owner, "z"); err != ErrGroupDissolved {
		t.Fatalf("rename dissolved: want ErrGroupDissolved, got %v", err)
	}
	if _, err := e.s.AddGroupMembers(ctx, gid, owner, []string{carol}); err != ErrGroupDissolved {
		t.Fatalf("invite dissolved: want ErrGroupDissolved, got %v", err)
	}
	if err := e.s.RemoveGroupMember(ctx, gid, owner, bob); err != ErrGroupDissolved {
		t.Fatalf("kick dissolved: want ErrGroupDissolved, got %v", err)
	}
	if err := e.s.LeaveGroup(ctx, gid, bob); err != ErrGroupDissolved {
		t.Fatalf("leave dissolved: want ErrGroupDissolved, got %v", err)
	}
	if err := e.s.DisbandGroup(ctx, gid, owner); err != ErrGroupDissolved {
		t.Fatalf("re-disband: want ErrGroupDissolved, got %v", err)
	}
	// 非成员也未被误加
	if ok, err := e.s.IsGroupMember(ctx, gid, outsider); err != nil || ok {
		t.Fatalf("outsider leaked in: ok=%v err=%v", ok, err)
	}
}

func TestGroupSendState(t *testing.T) {
	e := newGroupEnv(t)
	owner, peer, gid := e.user("a"), e.user("b"), e.groupID()
	ctx := t.Context()
	if _, _, err := e.s.GroupSendState(ctx, gid, owner); err != ErrGroupNotFound {
		t.Fatal("missing", err)
	}
	if err := e.s.CreateGroup(ctx, gid, "name", owner, []string{peer}); err != nil {
		t.Fatal(err)
	}
	check := func(uid string, wantStatus int8, want bool) {
		t.Helper()
		status, member, err := e.s.GroupSendState(ctx, strings.ToUpper(gid), uid)
		if err != nil || member != want || status != wantStatus {
			t.Fatalf("got status=%d member=%t err=%v", status, member, err)
		}
	}
	check(peer, GroupActive, true)
	if err := e.s.RemoveGroupMember(ctx, gid, owner, peer); err != nil {
		t.Fatal(err)
	}
	check(peer, GroupActive, false)
	if err := e.s.DisbandGroup(ctx, gid, owner); err != nil {
		t.Fatal(err)
	}
	check(peer, GroupDissolved, false)
	check(owner, GroupDissolved, true)
}
