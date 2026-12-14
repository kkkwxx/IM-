package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"

	"im/internal/perf"
)

type Message struct {
	ID        int64     `db:"id"`
	ConvID    string    `db:"conv_id"`
	Seq       int64     `db:"seq"`
	MsgID     string    `db:"msg_id"`
	Sender    string    `db:"sender"`
	Content   string    `db:"content"`
	Hop       uint32    `db:"hop"`
	CreatedAt time.Time `db:"created_at"`
}

var (
	ErrDuplicateMsg = errors.New("duplicate msg_id") // 幂等命中：调用方应查出已有 seq 返回
	ErrDuplicateSeq = errors.New("duplicate seq")    // 发号异常：seq 重号，正确性防线被触发
	ErrSeqAborted   = errors.New("sequence already closed")
)

func (s *Store) InsertMessage(ctx context.Context, m *Message) error {
	tx, err := s.db.BeginTxx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()

	// READ COMMITTED 下在写号位的同一条语句中检查迁移上限，避免单独查询。
	slot, err := tx.ExecContext(ctx,
		`INSERT INTO message_seq_slots (conv_id,seq,aborted)
   SELECT ?,?,FALSE FROM DUAL
   WHERE ? > COALESCE((SELECT legacy_seq FROM message_sync_watermarks WHERE conv_id=?),0)`,
		m.ConvID, m.Seq, m.Seq, m.ConvID)
	if err != nil {
		var me *mysql.MySQLError
		if !errors.As(err, &me) || me.Number != 1062 {
			return err
		}
		var aborted bool
		if err := tx.GetContext(ctx, &aborted,
			`SELECT aborted FROM message_seq_slots WHERE conv_id = ? AND seq = ?`, m.ConvID, m.Seq); err != nil {
			return err
		}
		if aborted {
			return ErrSeqAborted
		}
		return ErrDuplicateSeq
	}
	if n, err := slot.RowsAffected(); err != nil {
		return err
	} else if n == 0 {
		return ErrSeqAborted
	}

	_, err = tx.ExecContext(ctx,
		`INSERT INTO messages (conv_id, seq, msg_id, sender, content, hop, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?)`,
		m.ConvID, m.Seq, m.MsgID, m.Sender, m.Content, m.Hop, m.CreatedAt)
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 {
			// 区分两个唯一索引：幂等冲突是正常业务路径，重号是异常
			if strings.Contains(me.Message, "uk_conv_msg") {
				return ErrDuplicateMsg
			}
			if strings.Contains(me.Message, "uk_conv_seq") {
				return ErrDuplicateSeq
			}
		}
		return err
	}
	start := perf.Start()
	err = tx.Commit()
	perf.End(start, "commit")
	return err
}

// GetByMsgID 未找到时返回 (nil, nil)。
func (s *Store) GetByMsgID(ctx context.Context, convID, msgID string) (*Message, error) {
	var m Message
	err := s.db.GetContext(ctx, &m,
		`SELECT id, conv_id, seq, msg_id, sender, content, hop, created_at
		 FROM messages WHERE conv_id = ? AND msg_id = ?`, convID, msgID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &m, nil
}

// MaxSeq 返回会话最高已落库或关闭的序号，空会话返回 0。供发号器恢复用。
func (s *Store) MaxSeq(ctx context.Context, convID string) (int64, error) {
	var max int64
	err := s.db.GetContext(ctx, &max,
		`SELECT GREATEST(
		   COALESCE((SELECT MAX(seq) FROM message_seq_slots WHERE conv_id = ?), 0),
		   COALESCE((SELECT settled_seq FROM message_sync_watermarks WHERE conv_id = ?), 0)
		 )`, convID, convID)
	return max, err
}

// ListSettledMessages 只读取已结算前缀，避免客户端的游标越过可能晚提交的消息。
func (s *Store) ListSettledMessages(ctx context.Context, convID string, since int64, limit int) ([]Message, error) {
	var ms []Message
	err := s.db.SelectContext(ctx, &ms,
		`SELECT id, conv_id, seq, msg_id, sender, content, hop, created_at
		 FROM messages WHERE conv_id = ? AND seq > ?
		   AND seq <= COALESCE((SELECT settled_seq FROM message_sync_watermarks WHERE conv_id = ?), 0)
		 ORDER BY seq ASC LIMIT ?`, convID, since, convID, limit)
	return ms, err
}

// ListMessages 游标分页：seq > since 升序取 limit 条。
// 走 (conv_id, seq) 复合索引，范围扫描天然有序，无 filesort；禁用 OFFSET。
func (s *Store) ListMessages(ctx context.Context, convID string, since int64, limit int) ([]Message, error) {
	var ms []Message
	err := s.db.SelectContext(ctx, &ms,
		`SELECT id, conv_id, seq, msg_id, sender, content, hop, created_at
		 FROM messages WHERE conv_id = ? AND seq > ? ORDER BY seq ASC LIMIT ?`,
		convID, since, limit)
	return ms, err
}

// HistoryPage returns a descending page of settled messages, excluding before.
// Zero starts at the newest settled message.
func (s *Store) HistoryPage(ctx context.Context, id string, before int64, limit int) ([]Message, error) {
	var ms []Message
	err := s.db.SelectContext(ctx, &ms, `SELECT m.id,m.conv_id,m.seq,m.msg_id,m.sender,m.content,m.hop,m.created_at
 FROM messages m JOIN message_sync_watermarks w ON w.conv_id=m.conv_id
 WHERE m.conv_id=? AND m.seq<=w.settled_seq AND (?=0 OR m.seq<?)
 ORDER BY m.seq DESC LIMIT ?`, id, before, before, limit)
	return ms, err
}
