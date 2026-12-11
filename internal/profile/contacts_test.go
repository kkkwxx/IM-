package profile

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"im/internal/auth"
	"im/internal/store"
)

type contactFixture struct {
	change func(string, string, uint64, string) (store.Contact, error)
	list   func(string, string, uint64, int) ([]store.Contact, error)
}

func (f contactFixture) Contact(_ context.Context, _, peer string) (store.Contact, error) {
	return store.Contact{Profile: store.Profile{UID: peer}, State: "none"}, nil
}

func (f contactFixture) ChangeContact(_ context.Context, uid, peer string, version uint64, action string) (store.Contact, error) {
	return f.change(uid, peer, version, action)
}

func (f contactFixture) ListContacts(_ context.Context, uid, view string, after uint64, limit int) ([]store.Contact, error) {
	return f.list(uid, view, after, limit)
}

func (f contactFixture) PendingContacts(_ context.Context, _ string) (int, error) { return 2, nil }

func newContactTest(t *testing.T, fixture contactFixture, changed func(context.Context, string, string)) (*http.ServeMux, string) {
	t.Helper()
	mux := http.NewServeMux()
	secret := []byte("contacts-http-test-secret")
	token, err := auth.IssueAccessToken("alice", secret, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	RegisterContacts(mux, fixture, secret, changed)
	return mux, token
}

func TestContactHTTPAuthVersionAndEvents(t *testing.T) {
	const version = 1<<53 + 1
	var failure error
	var notifications [][2]string
	mux, token := newContactTest(t, contactFixture{change: func(uid, peer string, got uint64, action string) (store.Contact, error) {
		if uid != "alice" || peer != "BOB" || got != version || action != "accept" {
			t.Fatalf("unexpected mutation: %q %q %d %q", uid, peer, got, action)
		}
		return store.Contact{Profile: store.Profile{UID: "bob", Nickname: "Bob"}, Version: version + 1, State: "accepted"}, failure
	}}, func(_ context.Context, uid, peer string) {
		notifications = append(notifications, [2]string{uid, peer})
	})
	path := "/contacts/relationship"
	payload := fmt.Sprintf(`{"uid":"BOB","actor":"mallory","version":"%d","action":"accept"}`, version)
	requireResponse(t, request(mux, "", "PUT", path, strings.NewReader(payload)), http.StatusUnauthorized, "")
	requireResponse(t, request(mux, token, "PUT", path, strings.NewReader(`{"uid":"BOB","action":"accept"}`)), http.StatusBadRequest, "")
	requireResponse(t, request(mux, token, "PUT", path, strings.NewReader(payload)), http.StatusOK,
		`{"uid":"bob","nickname":"Bob","avatar_url":"","state":"accepted","incoming":false,"version":"9007199254740994"}`)
	failure = store.ErrContactConflict
	requireResponse(t, request(mux, token, "PUT", path, strings.NewReader(payload)), http.StatusConflict, "")
	failure = store.ErrContactForbidden
	requireResponse(t, request(mux, token, "PUT", path, strings.NewReader(payload)), http.StatusForbidden, "")
	if len(notifications) != 1 || notifications[0] != [2]string{"alice", "bob"} {
		t.Fatal(notifications)
	}
}

func TestContactHTTPListAndPending(t *testing.T) {
	mux, token := newContactTest(t, contactFixture{list: func(uid, view string, after uint64, limit int) ([]store.Contact, error) {
		if uid != "alice" || view != "incoming" || after != 9007199254740993 || limit != 21 {
			t.Fatalf("unexpected list arguments: %q %q %d %d", uid, view, after, limit)
		}
		rows := make([]store.Contact, limit)
		for i := range rows {
			rows[i] = store.Contact{PeerID: after + uint64(i+1), Profile: store.Profile{UID: fmt.Sprintf("peer-%d", i)}, Version: 1, State: "pending", Incoming: true}
		}
		return rows, nil
	}}, nil)
	requireResponse(t, request(mux, token, "GET", "/contacts?view=all", nil), http.StatusBadRequest, "")
	requireResponse(t, request(mux, token, "GET", "/contacts?view=incoming&after=-1", nil), http.StatusBadRequest, "")
	requireResponse(t, request(mux, token, "GET", "/contacts/pending", nil), http.StatusOK, `{"count":2}`)
	w := request(mux, token, "GET", "/contacts?view=incoming&after=9007199254740993", nil)
	requireResponse(t, w, http.StatusOK, "")
	var result struct {
		Contacts []json.RawMessage `json:"contacts"`
		Next     string            `json:"next_cursor"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &result); err != nil || len(result.Contacts) != 20 || result.Next != "9007199254741013" {
		t.Fatalf("list result: %s %v", w.Body.String(), err)
	}
}
