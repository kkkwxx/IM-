package store

import (
	"context"
	"testing"
)

func TestHistoryPage(t *testing.T) {
	s, id := testStore(t)
	for _, seq := range []int{1, 3, 4, 6} {
		_, err := s.db.Exec("INSERT INTO messages(conv_id,seq,msg_id,sender,content,created_at) VALUES (?,?,?,'alice','test',NOW())", id, seq, seq)
		if err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.db.Exec("INSERT INTO message_sync_watermarks(conv_id,settled_seq) VALUES (?,4)", id); err != nil {
		t.Fatal(err)
	}
	page, err := s.HistoryPage(context.Background(), id, 0, 2)
	if err != nil || len(page) != 2 || page[0].Seq != 4 || page[1].Seq != 3 {
		t.Fatalf("%v %v", page, err)
	}
	page, err = s.HistoryPage(context.Background(), id, 3, 2)
	if err != nil || len(page) != 1 || page[0].Seq != 1 {
		t.Fatalf("%v %v", page, err)
	}
}
