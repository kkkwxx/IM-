package store

import (
	"context"
	"crypto/rand"
	"errors"
	"slices"
	"strings"
	"testing"
)

func newContactTestStore(t *testing.T) (*Store, string) {
	t.Helper()
	s, _ := testUserStore(t)
	return s, "ct_" + strings.ToLower(rand.Text()[:16])
}

func createContactUsers(t *testing.T, s *Store, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := s.CreateUser(context.Background(), name, "hash"); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if _, err := s.db.Exec("DELETE FROM users WHERE username = ?", name); err != nil {
				t.Error(err)
			}
		})
	}
}

func TestContactsConcurrentApply(t *testing.T) {
	s, base := newContactTestStore(t)
	ctx := context.Background()
	a, b := base+"_a", base+"_b"
	createContactUsers(t, s, a, b)

	type result struct {
		uid, peer string
		contact   Contact
		err       error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for _, pair := range [][2]string{{a, b}, {b, a}} {
		go func() {
			<-start
			contact, err := s.ChangeContact(ctx, pair[0], pair[1], 0, "apply")
			results <- result{uid: pair[0], peer: pair[1], contact: contact, err: err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || first.contact.State != "pending" || first.contact.Version != 1 || first.contact.Incoming {
		t.Fatalf("winning application = %+v", first)
	}
	if !errors.Is(second.err, ErrContactConflict) {
		t.Fatalf("racing cross-application should conflict: %+v", second)
	}
	if got, err := s.Contact(ctx, first.peer, first.uid); err != nil || got.State != "pending" ||
		got.Version != 1 || !got.Incoming || got.Profile.UID != first.uid {
		t.Fatalf("recipient sees the one pending request: %+v, %v", got, err)
	}
}

func TestContactsConcurrentAccept(t *testing.T) {
	s, base := newContactTestStore(t)
	ctx := context.Background()
	a, b := base+"_a", base+"_b"
	createContactUsers(t, s, a, b)
	if _, err := s.ChangeContact(ctx, a, b, 0, "apply"); err != nil {
		t.Fatal(err)
	}

	type result struct {
		contact Contact
		err     error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for range 2 {
		go func() {
			<-start
			contact, err := s.ChangeContact(ctx, b, a, 1, "accept")
			results <- result{contact, err}
		}()
	}
	close(start)
	first, second := <-results, <-results
	if first.err != nil {
		first, second = second, first
	}
	if first.err != nil || first.contact.State != "accepted" || first.contact.Version != 2 {
		t.Fatalf("winning acceptance = %+v", first)
	}
	if !errors.Is(second.err, ErrContactConflict) {
		t.Fatalf("identical replay should conflict: %+v", second)
	}
	if got, err := s.Contact(ctx, a, b); err != nil || got.State != "accepted" || got.Version != 2 {
		t.Fatalf("accepted exactly once: %+v, %v", got, err)
	}
}

func TestContactsRejectStale(t *testing.T) {
	s, base := newContactTestStore(t)
	ctx := context.Background()
	a, b := base+"_a", base+"_b"
	createContactUsers(t, s, a, b)
	for _, step := range []struct {
		uid, peer string
		action    string
		version   uint64
		want      string
		wantErr   error
	}{
		{a, b, "accept", 0, "", ErrContactConflict},
		{a, b, "apply", 0, "pending", nil},
		{a, b, "accept", 1, "", ErrContactForbidden},
		{a, b, "reject", 1, "", ErrContactForbidden},
		{b, a, "apply", 1, "", ErrContactConflict},
		{b, a, "reject", 1, "rejected", nil},
		{a, b, "apply", 2, "pending", nil},
		{b, a, "accept", 1, "", ErrContactConflict},
		{b, a, "accept", 3, "accepted", nil},
		{a, b, "remove", 4, "removed", nil},
		{b, a, "apply", 5, "pending", nil},
	} {
		got, err := s.ChangeContact(ctx, step.uid, step.peer, step.version, step.action)
		if !errors.Is(err, step.wantErr) {
			t.Fatalf("%s from %q with version %d: error %v, want %v", step.action, step.uid, step.version, err, step.wantErr)
		}
		if err == nil && (got.State != step.want || got.Version != step.version+1) {
			t.Fatalf("%s from %q with version %d: %+v", step.action, step.uid, step.version, got)
		}
	}
	if got, err := s.Contact(ctx, a, b); err != nil || got.State != "pending" || got.Version != 6 || !got.Incoming {
		t.Fatalf("reverse request after removal: %+v, %v", got, err)
	}
}

func TestContactsCanonicalUID(t *testing.T) {
	s, base := newContactTestStore(t)
	ctx := context.Background()
	a, b := base+"_a", base+"_b"
	createContactUsers(t, s, a, b)
	aAlias, bAlias := strings.ToUpper(a), strings.ToUpper(b)

	if got, err := s.Contact(ctx, bAlias, aAlias); err != nil || got.State != "none" || got.Version != 0 ||
		got.Incoming || got.Profile.UID != a || got.PeerID == 0 {
		t.Fatalf("existing user before contact: %+v, %v", got, err)
	}
	if _, err := s.Contact(ctx, a, aAlias); !errors.Is(err, ErrContactSelf) {
		t.Fatalf("same account via alias: %v", err)
	}
	if _, err := s.ChangeContact(ctx, aAlias, a, 0, "apply"); !errors.Is(err, ErrContactSelf) {
		t.Fatalf("same account via alias: %v", err)
	}
	if _, err := s.Contact(ctx, aAlias, base+"_x"); !errors.Is(err, ErrContactUserNotFound) {
		t.Fatalf("missing peer: %v", err)
	}
	if _, err := s.ChangeContact(ctx, base+"_x", b, 0, "apply"); !errors.Is(err, ErrContactUserNotFound) {
		t.Fatalf("missing requester: %v", err)
	}
	if got, err := s.ChangeContact(ctx, bAlias, aAlias, 0, "apply"); err != nil || got.Profile.UID != a {
		t.Fatalf("alias application: %+v, %v", got, err)
	}
	if got, err := s.Contact(ctx, a, bAlias); err != nil || got.Profile.UID != b ||
		got.State != "pending" || !got.Incoming || got.Version != 1 {
		t.Fatalf("canonical reverse lookup: %+v, %v", got, err)
	}
}

func TestContactsListsAndCount(t *testing.T) {
	s, base := newContactTestStore(t)
	ctx := context.Background()
	a, b, c, d, e := base+"_a", base+"_z", base+"_c", base+"_d", base+"_e"
	// Insert one older peer before the viewer, and give the older peer a
	// lexically later UID so UID ordering would produce the wrong result.
	createContactUsers(t, s, b, a, c, d, e)
	if _, err := s.SetNickname(ctx, b, "联系人"); err != nil {
		t.Fatal(err)
	}

	change := func(uid, peer string, version uint64, action string) {
		t.Helper()
		if _, err := s.ChangeContact(ctx, uid, peer, version, action); err != nil {
			t.Fatalf("%s for %s and %s: %v", action, uid, peer, err)
		}
	}
	list := func(view string, after uint64, limit int, want ...string) []Contact {
		t.Helper()
		rows, err := s.ListContacts(ctx, strings.ToUpper(a), view, after, limit)
		if err != nil {
			t.Fatal(err)
		}
		got := []string{}
		for _, row := range rows {
			got = append(got, row.Profile.UID)
			if row.Incoming != (view == "incoming") {
				t.Fatalf("%s row direction: %+v", view, row)
			}
		}
		if !slices.Equal(got, want) {
			t.Fatalf("%s page after %d: got %v, want %v", view, after, got, want)
		}
		return rows
	}
	count := func(want int) {
		t.Helper()
		if got, err := s.PendingContacts(ctx, strings.ToUpper(a)); err != nil || got != want {
			t.Fatalf("pending = %d, %v, want %d", got, err, want)
		}
	}
	change(c, a, 0, "apply")
	change(b, a, 0, "apply")
	change(a, d, 0, "apply")
	change(a, e, 0, "apply")
	change(e, a, 1, "accept")
	count(2)
	first := list("incoming", 0, 1, b)[0]
	if first.Profile.Nickname != "联系人" || first.State != "pending" || first.Version != 1 {
		t.Fatalf("pending profile projection: %+v", first)
	}
	list("incoming", first.PeerID, 10, c)
	list("outgoing", 0, 10, d)
	list("friends", 0, 10, e)
	change(a, b, 1, "accept")
	change(a, c, 1, "reject")
	list("friends", 0, 10, b, e)
	list("incoming", 0, 10)
	count(0)
	change(b, a, 2, "remove")
	list("friends", 0, 10, e)
	list("outgoing", 0, 10, d)
}
