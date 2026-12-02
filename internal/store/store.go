package store

import (
	"context"
	"errors"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/jmoiron/sqlx"
)

type Store struct {
	db *sqlx.DB
}

func (s *Store) CheckConversationSchema(ctx context.Context) error {
	var columns int
	err := s.db.GetContext(ctx, &columns,
		`SELECT COUNT(*) FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = DATABASE()
		 AND ((TABLE_NAME IN ('messages', 'message_seq_slots', 'message_sync_watermarks') AND COLUMN_NAME = 'conv_id'
		       AND CHARACTER_MAXIMUM_LENGTH = 516 AND COLLATION_NAME = 'utf8mb4_0900_bin')
		   OR (TABLE_NAME = 'messages' AND COLUMN_NAME = 'msg_id' AND DATA_TYPE = 'varchar'
		       AND CHARACTER_MAXIMUM_LENGTH = 16 AND COLLATION_NAME = 'utf8mb4_0900_bin')
		   OR (TABLE_NAME = 'messages' AND COLUMN_NAME = 'hop' AND COLUMN_TYPE = 'int unsigned'
	       AND IS_NULLABLE = 'NO' AND COLUMN_DEFAULT = '0')
	   OR (TABLE_NAME = 'message_sync_watermarks' AND COLUMN_NAME IN ('direct_a','direct_b')
	       AND DATA_TYPE = 'varbinary' AND EXTRA LIKE '%VIRTUAL GENERATED%'))`)
	if err != nil {
		return err
	}
	if columns != 7 {
		return errors.New("conversation schema needs upgrade; apply schema.sql, migrate_conversation_ids.sql and migrate_direct_discovery.sql")
	}
	return nil
}

func Open(ctx context.Context, dsn string) (*Store, error) {
	db, err := sqlx.ConnectContext(ctx, "mysql", dsn)
	if err != nil {
		return nil, err
	}
	// [PRODUCTION NOTE] 池参数应随压测调整；MaxOpenConns 需与 MySQL max_connections 协调
	db.SetMaxOpenConns(50)
	db.SetMaxIdleConns(10)
	db.SetConnMaxLifetime(time.Hour)
	return &Store{db: db}, nil
}

func (s *Store) Close() error {
	return s.db.Close()
}

// DB 暴露底层句柄，供测试清理数据等受控场景使用。
func (s *Store) DB() *sqlx.DB {
	return s.db
}
