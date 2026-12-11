package store

import (
	"context"
	"testing"

	"im/internal/protocol"
)

func TestInbox(t *testing.T) {
	e := newGroupEnv(t)
	s, ctx := e.s, context.Background()
	a, b, g := e.user("a"), e.user("b"), e.groupID()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	check(s.CreateGroup(ctx, g, "小组", a, []string{b}))
	id := protocol.DirectConversationID(a, b)
	t.Cleanup(func() {
		cleanMessages(s, id)
		s.db.Exec("DELETE FROM inbox_settings WHERE uid IN (?,?)", a, b)
	})
	// Use a fixed timeline without pending slots so a running settlement worker
	// cannot advance the watermark between assertions.
	_, err := s.db.Exec(`INSERT INTO messages(conv_id,seq,msg_id,sender,content,created_at) VALUES
		(?,1,'a',?,'first',NOW()), (?,3,'b',?,'mine',NOW()), (?,5,'c',?,'later',NOW())`, id, a, id, b, id, a)
	check(err)
	_, err = s.db.Exec("INSERT INTO message_sync_watermarks(conv_id,settled_seq) VALUES (?,3)", id)
	check(err)
	rows, err := s.Inbox(ctx, b, "", 10)
	check(err)
	if len(rows) != 2 || rows[0].Group == nil || rows[1].Unread != 1 || rows[1].LastSeq != 3 || rows[1].Peer != a {
		t.Fatalf("%+v", rows)
	}
	yes := true
	check(s.PatchInbox(ctx, b, id, InboxPatch{Read: 5, Pinned: &yes}))
	check(s.PatchInbox(ctx, b, id, InboxPatch{Read: 1, Muted: &yes}))
	_, err = s.db.Exec("UPDATE message_sync_watermarks SET settled_seq=5 WHERE conv_id=?", id)
	check(err)
	rows, err = s.Inbox(ctx, b, rows[0].ID, 1)
	check(err)
	if len(rows) != 1 || rows[0].Read != 3 || rows[0].Unread != 1 || !rows[0].Pinned || !rows[0].Muted {
		t.Fatalf("%+v", rows)
	}
	rows, err = s.Inbox(ctx, a, "", 10)
	check(err)
	if len(rows) != 2 || rows[1].Pinned || rows[1].Muted || rows[1].Unread != 1 {
		t.Fatal(rows)
	}
	check(s.PatchInbox(ctx, b, "g:"+g, InboxPatch{Pinned: &yes}))
	check(s.LeaveGroup(ctx, g, b))
	if s.PatchInbox(ctx, b, "g:"+g, InboxPatch{Muted: &yes}) != ErrInboxAccess {
		t.Fatal("former member")
	}
	rows, err = s.Inbox(ctx, b, "", 10)
	check(err)
	if len(rows) != 1 || rows[0].ID != id {
		t.Fatal(rows)
	}
}
