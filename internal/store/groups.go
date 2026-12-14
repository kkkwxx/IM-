package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"github.com/jmoiron/sqlx"
)

type Group struct {
	ID          string     `db:"id"`
	Name        string     `db:"name"`
	OwnerUID    string     `db:"owner_uid"`
	Status      int8       `db:"status"`
	CreatedAt   time.Time  `db:"created_at"`
	UpdatedAt   time.Time  `db:"updated_at"`
	DissolvedAt *time.Time `db:"dissolved_at"`
}

const (
	GroupActive    int8 = 0
	GroupDissolved int8 = 1
)

// maxGroupMembers 群总人数上限（含 owner）。
const maxGroupMembers = 500

var (
	ErrGroupNotFound    = errors.New("group not found")
	ErrNotGroupOwner    = errors.New("not group owner")
	ErrGroupDissolved   = errors.New("group dissolved")
	ErrNotGroupMember   = errors.New("not group member")
	ErrOwnerCannotLeave = errors.New("owner cannot leave")
	ErrGroupFull        = errors.New("group full")
	ErrUserNotFound     = errors.New("user not found")
)

// CreateGroup 事务原子建群：去重成员、移除 owner、校验用户存在、
// 校验总人数（含 owner）≤500、插入 groups 与全部成员。任一用户不存在整批回滚。
func (s *Store) CreateGroup(ctx context.Context, id, name, ownerUID string, memberUIDs []string) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	uids, err := canonicalMembers(ctx, tx, append([]string{ownerUID}, memberUIDs...))
	if err != nil {
		return err
	}
	if len(uids) > maxGroupMembers {
		return ErrGroupFull
	}
	ownerUID = uids[0]

	now := time.Now()
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO `groups` (id, name, owner_uid, status, created_at, updated_at) "+
			`VALUES (?, ?, ?, ?, ?, ?)`,
		id, name, ownerUID, GroupActive, now, now); err != nil {
		return err
	}

	// 批量插入 owner 与成员
	placeholders := make([]string, 0, len(uids))
	insertArgs := make([]any, 0, len(uids)*3)
	for _, uid := range uids {
		placeholders = append(placeholders, "(?, ?, ?)")
		insertArgs = append(insertArgs, id, uid, now)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_members (group_id, uid, joined_at) VALUES `+
			strings.Join(placeholders, ", "), insertArgs...); err != nil {
		return err
	}
	return tx.Commit()
}

// GetGroup 未找到时返回 (nil, nil)。
func (s *Store) GetGroup(ctx context.Context, id string) (*Group, error) {
	id = strings.ToLower(id)
	var g Group
	err := s.db.GetContext(ctx, &g,
		`SELECT id, name, owner_uid, status, created_at, updated_at, dissolved_at
		 FROM `+"`groups`"+` WHERE id = ? AND CAST(id AS BINARY) = CAST(? AS BINARY)`, id, id)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &g, nil
}

// ListGroupsByMember 返回用户加入的群，按 created_at 倒序。
// 走 group_members 的 (uid, group_id) 索引再 join groups。
func (s *Store) ListGroupsByMember(ctx context.Context, uid string) ([]Group, error) {
	var gs []Group
	err := s.db.SelectContext(ctx, &gs,
		`SELECT g.id, g.name, g.owner_uid, g.status, g.created_at, g.updated_at, g.dissolved_at
		 FROM group_members gm JOIN `+"`groups`"+` g ON g.id = gm.group_id
		 WHERE gm.uid = ? ORDER BY g.created_at DESC`, uid)
	return gs, err
}

// ListGroupMembers 返回群成员 uid，按 uid 升序。
func (s *Store) ListGroupMembers(ctx context.Context, groupID string) ([]string, error) {
	var uids []string
	err := s.db.SelectContext(ctx, &uids,
		`SELECT u.username FROM group_members gm JOIN users u ON u.username = gm.uid
		 WHERE gm.group_id = ? ORDER BY u.username ASC`, groupID)
	return uids, err
}

// canonicalMembers uses the accounts table's comparison rules, then deduplicates the stored UIDs.
func canonicalMembers(ctx context.Context, tx *sqlx.Tx, input []string) ([]string, error) {
	if len(input) == 0 {
		return nil, nil
	}
	query, args, err := sqlx.In(`SELECT username FROM users WHERE username IN (?)`, input)
	if err != nil {
		return nil, err
	}
	var users []string
	if err := tx.SelectContext(ctx, &users, tx.Rebind(query), args...); err != nil {
		return nil, err
	}
	resolved := make(map[string]string, len(input))
	for _, uid := range users {
		resolved[uid] = uid
	}
	seen := make(map[string]bool, len(users))
	canonical := make([]string, 0, len(users))
	for _, inputUID := range input {
		uid, ok := resolved[inputUID]
		if !ok {
			err := tx.GetContext(ctx, &uid, `SELECT username FROM users WHERE username = ?`, inputUID)
			if errors.Is(err, sql.ErrNoRows) {
				return nil, ErrUserNotFound
			}
			if err != nil {
				return nil, err
			}
			resolved[inputUID] = uid
		}
		if !seen[uid] {
			canonical = append(canonical, uid)
			seen[uid] = true
		}
	}
	return canonical, nil
}

func (s *Store) GroupSendState(ctx context.Context, groupID, uid string) (int8, bool, error) {
	groupID = strings.ToLower(groupID)
	var status int8
	var member bool
	err := s.db.QueryRowContext(ctx,
		"SELECT g.status, gm.uid IS NOT NULL FROM `groups` g "+
			"LEFT JOIN group_members gm ON gm.group_id=g.id AND gm.uid=? "+
			"WHERE g.id=? AND CAST(g.id AS BINARY)=CAST(? AS BINARY)", uid, groupID, groupID).Scan(&status, &member)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, false, ErrGroupNotFound
	}
	return status, member, err
}

func (s *Store) IsGroupMember(ctx context.Context, groupID, uid string) (bool, error) {
	groupID = strings.ToLower(groupID)
	var n int
	err := s.db.GetContext(ctx, &n,
		`SELECT COUNT(*) FROM group_members gm JOIN `+"`groups`"+` g ON g.id = gm.group_id
		 WHERE g.id = ? AND CAST(g.id AS BINARY) = CAST(? AS BINARY) AND gm.uid = ?`, groupID, groupID, uid)
	return n > 0, err
}

// lockActiveGroup 在事务内行锁读取群：不存在 ErrGroupNotFound，已解散 ErrGroupDissolved。
// 所有群变更方法先锁群行，串行化同一群上的并发管理操作。
func lockActiveGroup(ctx context.Context, tx *sqlx.Tx, groupID string) (*Group, error) {
	var g Group
	err := tx.GetContext(ctx, &g,
		`SELECT id, name, owner_uid, status, created_at, updated_at, dissolved_at
		 FROM `+"`groups`"+` WHERE id = ? FOR UPDATE`, groupID)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrGroupNotFound
	}
	if err != nil {
		return nil, err
	}
	if g.Status == GroupDissolved {
		return nil, ErrGroupDissolved
	}
	return &g, nil
}

// RenameGroup 仅 owner 可改名；群不存在/已解散分别返回对应哨兵错误。
func (s *Store) RenameGroup(ctx context.Context, groupID, ownerUID, name string) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	g, err := lockActiveGroup(ctx, tx, groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return ErrNotGroupOwner
	}
	if _, err := tx.ExecContext(ctx,
		"UPDATE `groups` SET name = ?, updated_at = ? WHERE id = ?",
		name, time.Now(), groupID); err != nil {
		return err
	}
	return tx.Commit()
}

// AddGroupMembers 仅 owner 可邀请。事务内行锁群行串行化并发邀请：
// 跳过批内重复与已在群成员，返回实际新增数；任一用户不存在整批失败
// ErrUserNotFound；新增后总人数（含 owner）>500 返回 ErrGroupFull。
func (s *Store) AddGroupMembers(ctx context.Context, groupID, ownerUID string, uids []string) (int, error) {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()

	g, err := lockActiveGroup(ctx, tx, groupID)
	if err != nil {
		return 0, err
	}
	if g.OwnerUID != ownerUID {
		return 0, ErrNotGroupOwner
	}
	groupID = g.ID

	// 群行已锁，事务内读成员即一致快照
	var existing []string
	if err := tx.SelectContext(ctx, &existing,
		`SELECT u.username FROM group_members gm JOIN users u ON u.username = gm.uid WHERE gm.group_id = ?`, groupID); err != nil {
		return 0, err
	}
	inGroup := make(map[string]struct{}, len(existing))
	for _, uid := range existing {
		inGroup[uid] = struct{}{}
	}
	canonical, err := canonicalMembers(ctx, tx, uids)
	if err != nil {
		return 0, err
	}
	toAdd := make([]string, 0, len(uids))
	for _, uid := range canonical {
		if _, ok := inGroup[uid]; ok {
			continue
		}
		inGroup[uid] = struct{}{}
		toAdd = append(toAdd, uid)
	}
	if len(toAdd) == 0 {
		return 0, tx.Commit()
	}

	if len(existing)+len(toAdd) > maxGroupMembers {
		return 0, ErrGroupFull
	}

	now := time.Now()
	placeholders := make([]string, 0, len(toAdd))
	insertArgs := make([]any, 0, len(toAdd)*3)
	for _, uid := range toAdd {
		placeholders = append(placeholders, "(?, ?, ?)")
		insertArgs = append(insertArgs, groupID, uid, now)
	}
	if _, err := tx.ExecContext(ctx,
		`INSERT INTO group_members (group_id, uid, joined_at) VALUES `+
			strings.Join(placeholders, ", "), insertArgs...); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return len(toAdd), nil
}

// RemoveGroupMember 仅 owner 可踢人；不能踢 owner 本人（ErrOwnerCannotLeave），
// 目标非成员返回 ErrNotGroupMember。
func (s *Store) RemoveGroupMember(ctx context.Context, groupID, ownerUID, targetUID string) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	g, err := lockActiveGroup(ctx, tx, groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return ErrNotGroupOwner
	}
	if targetUID == g.OwnerUID {
		return ErrOwnerCannotLeave
	}
	if err := removeMember(ctx, tx, groupID, targetUID, g.OwnerUID); err != nil {
		return err
	}
	return tx.Commit()
}

// LeaveGroup 成员主动退群；owner 不能退群（ErrOwnerCannotLeave），
// 非成员返回 ErrNotGroupMember。
func (s *Store) LeaveGroup(ctx context.Context, groupID, uid string) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	g, err := lockActiveGroup(ctx, tx, groupID)
	if err != nil {
		return err
	}
	if uid == g.OwnerUID {
		return ErrOwnerCannotLeave
	}
	if err := removeMember(ctx, tx, groupID, uid, g.OwnerUID); err != nil {
		return err
	}
	return tx.Commit()
}

// removeMember 事务内校验成员存在后删除成员行。调用方已持有群行锁。
func removeMember(ctx context.Context, tx *sqlx.Tx, groupID, uid, ownerUID string) error {
	var isOwner bool
	if err := tx.GetContext(ctx, &isOwner,
		`SELECT uid = ? FROM group_members WHERE group_id = ? AND uid = ?`, ownerUID, groupID, uid); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotGroupMember
		}
		return err
	}
	if isOwner {
		return ErrOwnerCannotLeave
	}
	if _, err := tx.ExecContext(ctx,
		`DELETE FROM group_members WHERE group_id = ? AND uid = ?`, groupID, uid); err != nil {
		return err
	}
	return nil
}

// DisbandGroup 仅 owner 可解散。只更新 groups 的 status/dissolved_at，
// 保留 group_members 与 messages（历史可查）；解散后所有变更操作被拒绝。
func (s *Store) DisbandGroup(ctx context.Context, groupID, ownerUID string) error {
	tx, err := s.db.BeginTxx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()

	g, err := lockActiveGroup(ctx, tx, groupID)
	if err != nil {
		return err
	}
	if g.OwnerUID != ownerUID {
		return ErrNotGroupOwner
	}
	now := time.Now()
	if _, err := tx.ExecContext(ctx,
		"UPDATE `groups` SET status = ?, dissolved_at = ?, updated_at = ? WHERE id = ?",
		GroupDissolved, now, now, groupID); err != nil {
		return err
	}
	return tx.Commit()
}
