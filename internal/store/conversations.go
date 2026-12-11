package store

import (
	"context"
	"github.com/jmoiron/sqlx"
)

// ListDirectIDs reads the settled conversation index, including history from before the upgrade.
// Each side of the union reads at most one page from its participant index.
func (s *Store) ListDirectIDs(ctx context.Context, uid, after string, limit int) ([]string, error) {
	var ids []string
	err := s.db.SelectContext(ctx, &ids, `
		SELECT conv_id FROM (
		  (SELECT conv_id FROM message_sync_watermarks
		   WHERE direct_a = ? AND conv_id > ? AND settled_seq > 0 ORDER BY conv_id LIMIT ?)
		  UNION DISTINCT
		  (SELECT conv_id FROM message_sync_watermarks
		   WHERE direct_b = ? AND conv_id > ? AND settled_seq > 0 ORDER BY conv_id LIMIT ?)
		) AS conversations ORDER BY conv_id LIMIT ?`,
		uid, after, limit, uid, after, limit, limit)
	return ids, err
}

// KnownDirectIDs checks an already participant-filtered list in one query.
// Only an actual committed message establishes a direct conversation.
func (s *Store) KnownDirectIDs(ctx context.Context, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In("SELECT DISTINCT conv_id FROM messages WHERE conv_id IN (?)", ids)
	if err != nil {
		return nil, err
	}
	var result []string
	err = s.db.SelectContext(ctx, &result, query, args...)
	return result, err
}
