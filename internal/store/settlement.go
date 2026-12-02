package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

const (
	settlementConversationBatch = 64
	settlementSequenceBatch     = 128
)

type sequenceSlot struct {
	Seq     int64 `db:"seq"`
	Expired bool  `db:"expired"`
}

// SettleSequences 按会话扫描待结算号位，有会话用满一批时返回 true，便于立即继续处理积压。
func (s *Store) SettleSequences(ctx context.Context, gapGrace time.Duration) (bool, error) {
	var more bool
	var settleErr error
	var after string
	for {
		var convs []string
		if err := s.db.SelectContext(ctx, &convs,
			`SELECT DISTINCT conv_id FROM message_seq_slots
			 WHERE settled = FALSE AND conv_id > ? ORDER BY conv_id LIMIT ?`,
			after, settlementConversationBatch); err != nil {
			return more, errors.Join(settleErr, err)
		}
		for _, convID := range convs {
			if err := ctx.Err(); err != nil {
				return more, errors.Join(settleErr, err)
			}
			convCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			full, err := s.settleSequenceBatch(convCtx, convID, gapGrace)
			cancel()
			more = more || full
			if err != nil {
				settleErr = errors.Join(settleErr, fmt.Errorf("settle %q: %w", convID, err))
			}
		}
		if len(convs) < settlementConversationBatch {
			return more, settleErr
		}
		after = convs[len(convs)-1]
	}
}

func (s *Store) settleSequenceBatch(ctx context.Context, convID string, gapGrace time.Duration) (bool, error) {
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	// 只有结算任务锁会话水位行。发送请求各自占用自己的号位。
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO message_sync_watermarks (conv_id) VALUES (?)
		 ON DUPLICATE KEY UPDATE settled_seq = message_sync_watermarks.settled_seq`, convID); err != nil {
		return false, err
	}
	var before int64
	if err := tx.GetContext(ctx, &before,
		`SELECT settled_seq FROM message_sync_watermarks WHERE conv_id = ? FOR UPDATE`, convID); err != nil {
		return false, err
	}

	var slots []sequenceSlot
	if err := tx.SelectContext(ctx, &slots,
		`SELECT seq, created_at <= TIMESTAMPADD(MICROSECOND, ?, CURRENT_TIMESTAMP(6)) AS expired
		 FROM message_seq_slots WHERE conv_id = ? AND seq > ? ORDER BY seq LIMIT ?`,
		-gapGrace.Microseconds(), convID, before, settlementSequenceBatch); err != nil {
		return false, err
	}

	settled := before
	var missing []int64
	for i := 0; i < len(slots) && settled-before < settlementSequenceBatch; settled++ {
		next := settled + 1
		if slots[i].Seq == next {
			i++
			continue
		}
		if !slots[i].Expired {
			break
		}
		missing = append(missing, next)
	}
	if len(missing) > 0 {
		values := make([]string, 0, len(missing))
		args := make([]any, 0, len(missing)*2)
		for _, seq := range missing {
			values = append(values, "(?, ?, TRUE)")
			args = append(args, convID, seq)
		}
		// 迟到的写入与本次插入争同一主键。若写入先提交，该号位也可安全纳入水位。
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO message_seq_slots (conv_id, seq, aborted) VALUES `+strings.Join(values, ", ")+
				` ON DUPLICATE KEY UPDATE aborted = message_seq_slots.aborted`, args...); err != nil {
			return false, err
		}
	}
	if settled != before {
		if _, err := tx.ExecContext(ctx,
			`UPDATE message_seq_slots SET settled = TRUE WHERE conv_id = ? AND seq > ? AND seq <= ?`,
			convID, before, settled); err != nil {
			return false, err
		}
		if _, err := tx.ExecContext(ctx,
			`UPDATE message_sync_watermarks SET settled_seq = ? WHERE conv_id = ?`, settled, convID); err != nil {
			return false, err
		}
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return settled-before == settlementSequenceBatch, nil
}
