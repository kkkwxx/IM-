package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"

	"github.com/jmoiron/sqlx"
)

type Profile struct {
	UID       string `db:"uid"`
	Nickname  string `db:"nickname"`
	AvatarKey string `db:"avatar_key"`
}

const profileColumns = `u.username AS uid, COALESCE(p.nickname, '') AS nickname,
	COALESCE(p.avatar_key, '') AS avatar_key`

func getProfile(ctx context.Context, db sqlx.QueryerContext, uid string) (*Profile, error) {
	var profile Profile
	err := sqlx.GetContext(ctx, db, &profile, `SELECT `+profileColumns+`
		FROM users u LEFT JOIN user_profiles p ON p.user_id = u.id WHERE u.username = ?`, uid)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &profile, nil
}

func (s *Store) GetProfile(ctx context.Context, uid string) (*Profile, error) {
	return getProfile(ctx, s.db, uid)
}

func (s *Store) Profiles(ctx context.Context, uids []string) ([]Profile, error) {
	rows := []Profile{}
	if len(uids) == 0 {
		return rows, nil
	}
	query, args, err := sqlx.In(`SELECT `+profileColumns+`
		FROM users u LEFT JOIN user_profiles p ON p.user_id = u.id
		WHERE u.username IN (?) ORDER BY u.username`, uids)
	if err != nil {
		return nil, err
	}
	err = s.db.SelectContext(ctx, &rows, query, args...)
	return rows, err
}

var profileSearchEscape = strings.NewReplacer("!", "!!", "%", "!%", "_", "!_")

func (s *Store) SearchProfiles(ctx context.Context, query, after string, limit int) ([]Profile, error) {
	rows := []Profile{}
	literal := profileSearchEscape.Replace(query) + "%"
	prefix := profileSearchEscape.Replace(strings.TrimSpace(query)) + "%"
	// The first limit results of the union can only come from the first limit
	// results of either branch. Each branch can use its own prefix index.
	err := s.db.SelectContext(ctx, &rows, `SELECT `+profileColumns+`
		FROM (
			(SELECT id, username FROM users
			 WHERE (username LIKE ? ESCAPE '!' OR username LIKE ? ESCAPE '!')
			 AND (? = '' OR username > ?)
			 ORDER BY username LIMIT ?)
			UNION DISTINCT
			(SELECT u.id, u.username FROM user_profiles p JOIN users u ON u.id = p.user_id
			 WHERE p.nickname LIKE ? ESCAPE '!' AND (? = '' OR u.username > ?)
			 ORDER BY u.username LIMIT ?)
		) matched JOIN users u ON u.id = matched.id
		LEFT JOIN user_profiles p ON p.user_id = u.id
		ORDER BY u.username LIMIT ?`, literal, prefix, after, after, limit, prefix, after, after, limit, limit)
	return rows, err
}

func (s *Store) SetNickname(ctx context.Context, uid, nickname string) (*Profile, error) {
	return s.updateProfile(ctx, uid, `p.nickname = ?`, nickname)
}

func (s *Store) SetAvatar(ctx context.Context, uid, key string, png []byte) (*Profile, error) {
	return s.updateProfile(ctx, uid, `p.avatar_key = NULLIF(?, ''), p.avatar_png = ?`, key, png)
}

// updateProfile uses fixed assignments from its callers and locks the profile row
// through the write and readback. Creation only upserts the account's primary key.
func (s *Store) updateProfile(ctx context.Context, uid, assignment string, args ...any) (*Profile, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `INSERT INTO user_profiles (user_id)
		SELECT id FROM users WHERE username = ? ON DUPLICATE KEY UPDATE user_id = user_profiles.user_id`, uid); err != nil {
		return nil, err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE user_profiles p JOIN users u ON u.id = p.user_id SET `+
		assignment+` WHERE u.username = ?`, append(args, uid)...); err != nil {
		return nil, err
	}
	profile, err := getProfile(ctx, tx, uid)
	if err != nil {
		return nil, err
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return profile, nil
}

func (s *Store) GetAvatar(ctx context.Context, key string) ([]byte, error) {
	var png []byte
	err := s.db.GetContext(ctx, &png, `SELECT avatar_png FROM user_profiles WHERE avatar_key = ?`, key)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return png, err
}
