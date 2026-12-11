package store

import (
	"bytes"
	"context"
	"testing"
)

func TestProfileStore(t *testing.T) {
	s, base := testUserStore(t)
	ctx := context.Background()
	a, b, c := base+"_a", base+"_b", base+"xc"
	spaced := " " + base + "_d"
	for _, uid := range []string{a, b, c, spaced} {
		if err := s.CreateUser(ctx, uid, "hash"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.db.Exec("DELETE FROM users WHERE username = ?", uid) })
	}
	old, err := s.GetProfile(ctx, a)
	if err != nil || old == nil || old.UID != a || old.Nickname != "" || old.AvatarKey != "" {
		t.Fatalf("existing account: %+v, %v", old, err)
	}
	key := "0123456789abcdef0123456789abcdef"
	png := []byte("normalized avatar")
	if p, err := s.SetAvatar(ctx, a, key, png); err != nil || p == nil || p.AvatarKey != key {
		t.Fatalf("set avatar: %+v, %v", p, err)
	}
	if p, err := s.SetNickname(ctx, a, "测试资料"); err != nil || p == nil || p.AvatarKey != key || p.Nickname != "测试资料" {
		t.Fatalf("set nickname: %+v, %v", p, err)
	}
	if p, err := s.SetAvatar(ctx, b, key, []byte("other image")); err == nil {
		t.Fatalf("duplicate avatar key updated a profile: %+v", p)
	}
	if got, err := s.GetAvatar(ctx, key); err != nil || !bytes.Equal(got, png) {
		t.Fatalf("get avatar: %q, %v", got, err)
	}
	if p, err := s.SetNickname(ctx, c, base+"_nickname"); err != nil || p == nil {
		t.Fatalf("set matching nickname: %+v, %v", p, err)
	}
	first, err := s.SearchProfiles(ctx, base+"_", "", 1)
	if err != nil || len(first) != 1 || first[0].UID != a {
		t.Fatalf("first search page: %+v, %v", first, err)
	}
	next, err := s.SearchProfiles(ctx, base+"_", a, 20)
	if err != nil || len(next) != 2 || next[0].UID != b || next[1].UID != c {
		t.Fatalf("next search page: %+v, %v", next, err)
	}
	next, err = s.SearchProfiles(ctx, " "+base+"_", "", 20)
	if err != nil || len(next) != 4 || next[0].UID != spaced || next[3].UID != c {
		t.Fatalf("literal and trimmed prefixes: %+v, %v", next, err)
	}
	rows, err := s.Profiles(ctx, []string{a, a, b, base + "_missing"})
	if err != nil || len(rows) != 2 || rows[0].UID != a || rows[0].Nickname != "测试资料" || rows[1].UID != b {
		t.Fatalf("batch: %+v, %v", rows, err)
	}
	if p, err := s.SetAvatar(ctx, a, "", nil); err != nil || p == nil || p.AvatarKey != "" || p.Nickname != "测试资料" {
		t.Fatalf("clear avatar: %+v, %v", p, err)
	}
	if got, err := s.GetAvatar(ctx, key); err != nil || got != nil {
		t.Fatalf("removed avatar: %v, %v", got, err)
	}
	if p, err := s.SetNickname(ctx, base+"_missing", "new"); err != nil || p != nil {
		t.Fatalf("missing account: %+v, %v", p, err)
	}
}
