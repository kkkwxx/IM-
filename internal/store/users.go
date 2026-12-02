package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/go-sql-driver/mysql"
)

type User struct {
	ID           int64     `db:"id"`
	Username     string    `db:"username"`
	PasswordHash string    `db:"password_hash"`
	CreatedAt    time.Time `db:"created_at"`
}

type RefreshToken struct {
	ID        int64     `db:"id"`
	UID       string    `db:"uid"`
	TokenHash string    `db:"token_hash"`
	ExpiresAt time.Time `db:"expires_at"`
	CreatedAt time.Time `db:"created_at"`
}

var ErrDuplicateUser = errors.New("username already exists")

func (s *Store) CreateUser(ctx context.Context, username, passwordHash string) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO users (username, password_hash, created_at) VALUES (?, ?, ?)`,
		username, passwordHash, time.Now())
	if err != nil {
		var me *mysql.MySQLError
		if errors.As(err, &me) && me.Number == 1062 && strings.Contains(me.Message, "uk_username") {
			return ErrDuplicateUser
		}
		return err
	}
	return nil
}

// GetUserByName 未找到时返回 (nil, nil)。
func (s *Store) GetUserByName(ctx context.Context, username string) (*User, error) {
	var u User
	err := s.db.GetContext(ctx, &u,
		`SELECT id, username, password_hash, created_at FROM users WHERE username = ?`, username)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &u, nil
}

func (s *Store) FindUID(ctx context.Context, username string) (string, error) {
	var uid string
	err := s.db.GetContext(ctx, &uid, `SELECT username FROM users WHERE username = ?`, username)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return uid, err
}

func (s *Store) SaveRefreshToken(ctx context.Context, uid, tokenHash string, expiresAt time.Time) error {
	_, err := s.db.ExecContext(ctx,
		`INSERT INTO refresh_tokens (uid, token_hash, expires_at, created_at) VALUES (?, ?, ?, ?)`,
		uid, tokenHash, expiresAt, time.Now())
	return err
}

// RotateRefreshToken 持行锁签发新凭据，事务提交后旧哈希才失效。
// prepare 仅在旧 token 有效时调用，返回新 refresh token 的哈希。
func (s *Store) RotateRefreshToken(ctx context.Context, tokenHash string, expiresAt time.Time, prepare func(uid string) (string, error)) (bool, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	var rt RefreshToken
	err = tx.GetContext(ctx, &rt,
		`SELECT id, uid, token_hash, expires_at, created_at
		 FROM refresh_tokens WHERE token_hash = ? FOR UPDATE`, tokenHash)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !time.Now().Before(rt.ExpiresAt) {
		if _, err := tx.ExecContext(ctx, `DELETE FROM refresh_tokens WHERE id = ?`, rt.ID); err != nil {
			return false, err
		}
		return false, tx.Commit()
	}
	newHash, err := prepare(rt.UID)
	if err != nil {
		return false, err
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE refresh_tokens SET token_hash = ?, expires_at = ?, created_at = ? WHERE id = ?`,
		newHash, expiresAt, time.Now(), rt.ID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
