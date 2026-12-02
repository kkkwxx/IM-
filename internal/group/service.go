package group

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"unicode/utf8"

	"im/internal/store"
)

// ErrInvalidName 群名称 trim 后按 rune 数须为 1~64。
var ErrInvalidName = errors.New("invalid group name")

// groupStore 是群业务对存储层的最小依赖，方法集合与 store.Store 一致。
type groupStore interface {
	CreateGroup(ctx context.Context, id, name, ownerUID string, memberUIDs []string) error
	GetGroup(ctx context.Context, id string) (*store.Group, error)
	ListGroupsByMember(ctx context.Context, uid string) ([]store.Group, error)
	ListGroupMembers(ctx context.Context, groupID string) ([]string, error)
	IsGroupMember(ctx context.Context, groupID, uid string) (bool, error)
	RenameGroup(ctx context.Context, groupID, ownerUID, name string) error
	AddGroupMembers(ctx context.Context, groupID, ownerUID string, uids []string) (int, error)
	RemoveGroupMember(ctx context.Context, groupID, ownerUID, targetUID string) error
	LeaveGroup(ctx context.Context, groupID, uid string) error
	DisbandGroup(ctx context.Context, groupID, ownerUID string) error
}

type Service struct {
	store groupStore
}

func NewService(st groupStore) *Service {
	return &Service{store: st}
}

func validateName(name string) (string, error) {
	name = strings.TrimSpace(name)
	n := utf8.RuneCountInString(name)
	if n < 1 || n > 64 {
		return "", ErrInvalidName
	}
	return name, nil
}

// Create 建群：crypto/rand 8 字节 hex 作群 ID（16 字符），名称 trim 后校验。
func (s *Service) Create(ctx context.Context, ownerUID, name string, members []string) (*store.Group, error) {
	name, err := validateName(name)
	if err != nil {
		return nil, err
	}
	b := make([]byte, 8)
	if _, err := rand.Read(b); err != nil {
		return nil, err
	}
	id := hex.EncodeToString(b)
	if err := s.store.CreateGroup(ctx, id, name, ownerUID, members); err != nil {
		return nil, err
	}
	g, err := s.store.GetGroup(ctx, id)
	if err != nil {
		return nil, err
	}
	if g == nil {
		return nil, store.ErrGroupNotFound
	}
	return g, nil
}

func (s *Service) List(ctx context.Context, uid string) ([]store.Group, error) {
	gs, err := s.store.ListGroupsByMember(ctx, uid)
	if err != nil {
		return nil, err
	}
	if gs == nil {
		gs = []store.Group{}
	}
	return gs, nil
}

// Get 先查成员关系：非成员与不存在的群统一 ErrGroupNotFound，不泄露群存在。
func (s *Service) Get(ctx context.Context, groupID, uid string) (*store.Group, error) {
	ok, err := s.store.IsGroupMember(ctx, groupID, uid)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, store.ErrGroupNotFound
	}
	g, err := s.store.GetGroup(ctx, groupID)
	if err != nil {
		return nil, err
	}
	if g == nil {
		return nil, store.ErrGroupNotFound
	}
	return g, nil
}

// Members 与 Get 相同的隐藏策略。
func (s *Service) Members(ctx context.Context, groupID, uid string) ([]string, error) {
	ok, err := s.store.IsGroupMember(ctx, groupID, uid)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, store.ErrGroupNotFound
	}
	return s.store.ListGroupMembers(ctx, groupID)
}

func (s *Service) Rename(ctx context.Context, groupID, ownerUID, name string) error {
	name, err := validateName(name)
	if err != nil {
		return err
	}
	return s.store.RenameGroup(ctx, groupID, ownerUID, name)
}

func (s *Service) Invite(ctx context.Context, groupID, ownerUID string, uids []string) (int, error) {
	return s.store.AddGroupMembers(ctx, groupID, ownerUID, uids)
}

func (s *Service) Kick(ctx context.Context, groupID, ownerUID, targetUID string) error {
	return s.store.RemoveGroupMember(ctx, groupID, ownerUID, targetUID)
}

func (s *Service) Leave(ctx context.Context, groupID, uid string) error {
	return s.store.LeaveGroup(ctx, groupID, uid)
}

func (s *Service) Disband(ctx context.Context, groupID, ownerUID string) error {
	return s.store.DisbandGroup(ctx, groupID, ownerUID)
}

// AuthorizeSend 发消息鉴权，顺序钉死：群存在 → active → 当前成员。
func (s *Service) AuthorizeSend(ctx context.Context, groupID, uid string) error {
	g, err := s.store.GetGroup(ctx, groupID)
	if err != nil {
		return err
	}
	if g == nil {
		return store.ErrGroupNotFound
	}
	if g.Status == store.GroupDissolved {
		return store.ErrGroupDissolved
	}
	ok, err := s.store.IsGroupMember(ctx, groupID, uid)
	if err != nil {
		return err
	}
	if !ok {
		return store.ErrNotGroupMember
	}
	return nil
}

// CanRead 只查当前成员关系：解散不阻断读历史；退群/被踢后不可读。
func (s *Service) CanRead(ctx context.Context, groupID, uid string) (bool, error) {
	return s.store.IsGroupMember(ctx, groupID, uid)
}

// MemberUIDs 供 logic 扇出使用，不做请求者成员校验。
func (s *Service) MemberUIDs(ctx context.Context, groupID string) ([]string, error) {
	return s.store.ListGroupMembers(ctx, groupID)
}
