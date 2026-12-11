package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"im/internal/protocol"
)

type InboxGroup struct {
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Owner   string    `json:"owner_uid"`
	Status  int8      `json:"status"`
	Created time.Time `json:"created_at"`
}

type Summary struct {
	ID        string      `json:"conv_id"`
	Peer      string      `json:"peer_uid,omitempty"`
	Group     *InboxGroup `json:"group,omitempty"`
	LastSeq   int64       `json:"last_seq,string"`
	Sender    string      `json:"sender"`
	Preview   string      `json:"preview"`
	Timestamp int64       `json:"timestamp_ms"`
	Read      int64       `json:"read_seq,string"`
	Unread    int64       `json:"unread"`
	Pinned    bool        `json:"pinned"`
	Muted     bool        `json:"muted"`
}

func peerFor(uid, id string) string {
	a, b, ok := protocol.DirectParticipants(id)
	if !ok {
		return ""
	}
	if a == uid {
		return b
	}
	if b == uid {
		return a
	}
	return ""
}

// Page by immutable IDs. Only use messages covered by the settlement watermark.
// A group with no messages still belongs in the inbox.
func (s *Store) Inbox(ctx context.Context, uid, after string, limit int) ([]Summary, error) {
	rows, err := s.db.QueryContext(ctx, `
 WITH ids AS (
 SELECT conv_id FROM message_sync_watermarks WHERE direct_a=? AND settled_seq>0 AND conv_id>?
 UNION DISTINCT
 SELECT conv_id FROM message_sync_watermarks WHERE direct_b=? AND settled_seq>0 AND conv_id>?
 UNION DISTINCT
 SELECT CONCAT('g:',group_id) COLLATE utf8mb4_0900_bin AS conv_id FROM group_members
 WHERE uid=? AND CONCAT('g:',group_id) COLLATE utf8mb4_0900_bin>?
 ORDER BY conv_id LIMIT ?
 )
 SELECT i.conv_id, COALESCE(g.name,''),COALESCE(g.owner_uid,''),COALESCE(g.status,0),g.created_at,
 COALESCE(m.seq,0),COALESCE(m.sender,''),COALESCE(LEFT(m.content,160),''),m.created_at,
 COALESCE(p.read_seq,0),COALESCE(p.pinned,0),COALESCE(p.muted,0),
 (SELECT COUNT(*) FROM messages u WHERE u.conv_id=i.conv_id AND u.seq>COALESCE(p.read_seq,0)
 AND u.seq<=w.settled_seq AND CAST(u.sender AS BINARY)<>CAST(? AS BINARY))
 FROM ids i
 LEFT JOIN message_sync_watermarks w ON w.conv_id=i.conv_id
 LEFT JOIN `+"`groups`"+` g ON i.conv_id LIKE 'g:%' AND g.id=SUBSTRING(i.conv_id,3) COLLATE utf8mb4_0900_ai_ci
 LEFT JOIN inbox_settings p ON p.uid=? AND p.conv_id=i.conv_id
 LEFT JOIN messages m ON m.conv_id=i.conv_id AND m.seq=(
 SELECT x.seq FROM messages x WHERE x.conv_id=i.conv_id AND x.seq<=w.settled_seq ORDER BY x.seq DESC LIMIT 1)
 ORDER BY i.conv_id`, uid, after, uid, after, uid, after, limit, uid, uid)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Summary{}
	for rows.Next() {
		var item Summary
		var g InboxGroup
		var created, sent sql.NullTime
		if err := rows.Scan(&item.ID, &g.Name, &g.Owner, &g.Status, &created, &item.LastSeq, &item.Sender, &item.Preview, &sent, &item.Read, &item.Pinned, &item.Muted, &item.Unread); err != nil {
			return nil, err
		}
		if created.Valid {
			g.ID = strings.TrimPrefix(item.ID, "g:")
			g.Created = created.Time
			item.Group = &g
		} else {
			item.Peer = peerFor(uid, item.ID)
		}
		if sent.Valid {
			item.Timestamp = sent.Time.UnixMilli()
		}
		out = append(out, item)
	}
	return out, rows.Err()
}

type InboxPatch struct {
	ID     string `json:"conv_id"`
	Read   int64  `json:"read_seq,string"`
	Pinned *bool  `json:"pinned"`
	Muted  *bool  `json:"muted"`
}

var ErrInboxAccess = errors.New("conversation unavailable")

func (s *Store) PatchInbox(ctx context.Context, uid, id string, patch InboxPatch) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	group := strings.HasPrefix(id, "g:")
	if group {
		var found int
		err = tx.QueryRowContext(ctx, "SELECT 1 FROM group_members WHERE uid=? AND group_id=? AND BINARY group_id=BINARY ? FOR SHARE", uid, id[2:], id[2:]).Scan(&found)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrInboxAccess
		}
		if err != nil {
			return err
		}
	} else if peerFor(uid, id) == "" {
		return ErrInboxAccess
	}
	var settled int64
	err = tx.QueryRowContext(ctx, "SELECT settled_seq FROM message_sync_watermarks WHERE conv_id=?", id).Scan(&settled)
	if errors.Is(err, sql.ErrNoRows) {
		if !group {
			return ErrInboxAccess
		}
	} else if err != nil {
		return err
	}
	read := min(patch.Read, settled)
	_, err = tx.ExecContext(ctx, `INSERT INTO inbox_settings(uid,conv_id,read_seq,pinned,muted)
 VALUES (?,?,?,COALESCE(?,0),COALESCE(?,0))
 ON DUPLICATE KEY UPDATE read_seq=GREATEST(read_seq,?),pinned=COALESCE(?,pinned),muted=COALESCE(?,muted)`,
		uid, id, read, patch.Pinned, patch.Muted, read, patch.Pinned, patch.Muted)
	if err != nil {
		return err
	}
	return tx.Commit()
}
