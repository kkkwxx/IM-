package logic

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"
	"time"

	"im/internal/auth"
	"im/internal/store"
)

type historyStub struct{ calls int }

func (h *historyStub) IsGroupMember(_ context.Context, gid, uid string) (bool, error) {
	return gid == "0123456789abcdef" && uid == "alice", nil
}

func (h *historyStub) HistoryPage(_ context.Context, id string, before int64, limit int) ([]store.Message, error) {
	h.calls++
	return []store.Message{
		{ConvID: id, Seq: 9007199254740993, Sender: "alice"},
		{ConvID: id, Seq: 5, Sender: "bob"},
		{ConvID: id, Seq: 2, Sender: "bob"},
	}, nil
}

func TestHistoryAccessAndOrdering(t *testing.T) {
	secret := []byte("history-test")
	token, err := auth.IssueAccessToken("alice", secret, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	stub := new(historyStub)
	handler := History(stub, secret)
	for _, tc := range []struct {
		query  string
		status int
	}{
		{"p:alice:bob&limit=2", 200},
		{"p:bob:charlie", 403},
		{"g:0123456789abcdef&limit=2", 200},
		{"g:ffffffffffffffff", 403},
		{"p:alice:bob&before_seq=-1", 400},
		{"p:alice:bob&limit=500", 400},
		{"p:alice:bob", 401},
	} {
		req := httptest.NewRequest("GET", "/messages/history?conv_id="+tc.query, nil)
		if tc.status != 401 {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.status {
			t.Fatalf("%s: %d", tc.query, w.Code)
		}
		if w.Code == 200 {
			var page struct {
				Messages []historyMessage
				HasMore  bool
			}
			if err := json.Unmarshal(w.Body.Bytes(), &page); err != nil {
				t.Fatal(err)
			}
			if !page.HasMore || len(page.Messages) != 2 || page.Messages[0].Seq != 5 || page.Messages[1].Seq != 9007199254740993 {
				t.Fatalf("%+v", page)
			}
		}
	}
	if stub.calls != 2 {
		t.Fatalf("unexpected reads %d", stub.calls)
	}
}
