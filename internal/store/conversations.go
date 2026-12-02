package store

import "context"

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
