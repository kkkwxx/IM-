package store

import (
	"context"
	"slices"
	"testing"

	"im/internal/protocol"
)

func TestDirectDiscoveryIndex(t *testing.T) {
	s, _ := testStore(t)
	ctx := context.Background()
	const user = "discovery-user"
	want := []string{
		protocol.DirectConversationID(user, "alpha"),
		protocol.DirectConversationID(user, "omega"),
		protocol.DirectConversationID(user, "has:colon"),
		protocol.DirectConversationID(user, user),
	}
	slices.Sort(want)
	ids := append(slices.Clone(want), "g:discovery-group", protocol.DirectConversationID("elsewhere", "unrelated"))
	for _, id := range ids {
		if _, err := s.db.Exec(`INSERT INTO message_sync_watermarks (conv_id, settled_seq) VALUES (?, 1)`, id); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.db.Exec("DELETE FROM message_sync_watermarks WHERE conv_id = ?", id) })
	}
	var found []string
	after := ""
	for {
		page, err := s.ListDirectIDs(ctx, user, after, 2)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		found = append(found, page...)
		after = page[len(page)-1]
	}
	if !slices.Equal(found, want) {
		t.Fatalf("found %v, want %v", found, want)
	}
	page, err := s.ListDirectIDs(ctx, "Discovery-user", "", 10)
	if err != nil || len(page) != 0 {
		t.Fatalf("case alias returned %v, %v", page, err)
	}
}
