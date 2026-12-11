package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
)

var (
	ErrContactConflict     = errors.New("contact state or version conflict")
	ErrContactForbidden    = errors.New("only the contact request recipient can respond")
	ErrContactUserNotFound = errors.New("contact user not found")
	ErrContactSelf         = errors.New("cannot add yourself as a contact")
)

type Contact struct {
	PeerID   uint64
	Profile  Profile
	State    string
	Incoming bool
	Version  uint64
}

type contactPair struct {
	contact     Contact
	actorID     uint64
	requesterID uint64
}

func (s *Store) contactPair(ctx context.Context, uid, peer string) (contactPair, error) {
	var pair contactPair
	c := &pair.contact
	err := s.db.QueryRowContext(ctx, `SELECT a.id, u.id, `+profileColumns+`,
		COALESCE(r.state, 'none'), COALESCE(r.requester_id, 0), COALESCE(r.version, 0)
		FROM users a JOIN users u ON u.username = ?
		LEFT JOIN user_profiles p ON p.user_id = u.id
		LEFT JOIN user_contacts r ON r.user_low_id = LEAST(a.id, u.id)
			AND r.user_high_id = GREATEST(a.id, u.id)
		WHERE a.username = ?`, peer, uid).Scan(&pair.actorID, &c.PeerID,
		&c.Profile.UID, &c.Profile.Nickname, &c.Profile.AvatarKey, &c.State, &pair.requesterID, &c.Version)
	if errors.Is(err, sql.ErrNoRows) {
		return contactPair{}, ErrContactUserNotFound
	}
	if err != nil {
		return contactPair{}, err
	}
	if pair.actorID == c.PeerID {
		return contactPair{}, ErrContactSelf
	}
	c.Incoming = c.State == "pending" && pair.requesterID == c.PeerID
	return pair, nil
}

func (s *Store) Contact(ctx context.Context, uid, peer string) (Contact, error) {
	pair, err := s.contactPair(ctx, uid, peer)
	return pair.contact, err
}

func (s *Store) ChangeContact(ctx context.Context, uid, peer string, version uint64, action string) (Contact, error) {
	pair, err := s.contactPair(ctx, uid, peer)
	if err != nil {
		return Contact{}, err
	}
	c := pair.contact
	if version != c.Version {
		return Contact{}, ErrContactConflict
	}
	requesterID := pair.requesterID
	var state string
	switch action {
	case "apply":
		if c.State != "none" && c.State != "rejected" && c.State != "removed" {
			return Contact{}, ErrContactConflict
		}
		state = "pending"
		requesterID = pair.actorID
	case "accept", "reject":
		if c.State != "pending" {
			return Contact{}, ErrContactConflict
		}
		if !c.Incoming {
			return Contact{}, ErrContactForbidden
		}
		state = "accepted"
		if action == "reject" {
			state = "rejected"
		}
	case "remove":
		if c.State != "accepted" {
			return Contact{}, ErrContactConflict
		}
		state = "removed"
	default:
		return Contact{}, ErrContactConflict
	}

	low, high := min(pair.actorID, c.PeerID), max(pair.actorID, c.PeerID)
	if c.State == "none" {
		// The primary key selects one winner when both users apply.
		_, err := s.db.ExecContext(ctx, `INSERT INTO user_contacts
			(user_low_id, user_high_id, requester_id, state, version) VALUES (?, ?, ?, 'pending', 1)`,
			low, high, requesterID)
		var mysqlErr *mysql.MySQLError
		if errors.As(err, &mysqlErr) {
			switch mysqlErr.Number {
			case 1062:
				return Contact{}, ErrContactConflict
			case 1452:
				return Contact{}, ErrContactUserNotFound
			}
		}
		if err != nil {
			return Contact{}, err
		}
	} else {
		// A matching version guarantees the validation used the current row.
		result, err := s.db.ExecContext(ctx, `UPDATE user_contacts
			SET requester_id = ?, state = ?, version = version + 1
			WHERE user_low_id = ? AND user_high_id = ? AND version = ?`,
			requesterID, state, low, high, version)
		if err != nil {
			return Contact{}, err
		}
		changed, err := result.RowsAffected()
		if err != nil {
			return Contact{}, err
		}
		if changed == 0 {
			return Contact{}, ErrContactConflict
		}
	}
	c.State, c.Incoming, c.Version = state, false, version+1
	return c, nil
}

func (s *Store) contactUserID(ctx context.Context, uid string) (uint64, error) {
	var id uint64
	err := s.db.GetContext(ctx, &id, `SELECT id FROM users WHERE username = ?`, uid)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, ErrContactUserNotFound
	}
	return id, err
}

func (s *Store) ListContacts(ctx context.Context, uid, view string, after uint64, limit int) ([]Contact, error) {
	actorID, err := s.contactUserID(ctx, uid)
	if err != nil {
		return nil, err
	}
	state := "pending"
	var direction string
	switch view {
	case "friends":
		state = "accepted"
	case "incoming":
		direction = " AND requester_id <> ?"
	case "outgoing":
		direction = " AND requester_id = ?"
	default:
		return nil, fmt.Errorf("invalid contacts view %q", view)
	}
	args := []any{actorID, state, after}
	if direction != "" {
		args = append(args, actorID)
	}
	args = append(args, limit)
	args = append(args, args...)
	args = append(args, limit)

	rows, err := s.db.QueryContext(ctx, `SELECT r.peer_id, `+profileColumns+`, r.state, r.version
		FROM (
			(SELECT user_high_id AS peer_id, state, version FROM user_contacts
			 WHERE user_low_id = ? AND state = ? AND user_high_id > ?`+direction+`
			 ORDER BY user_high_id LIMIT ?)
			UNION ALL
			(SELECT user_low_id AS peer_id, state, version FROM user_contacts
			 WHERE user_high_id = ? AND state = ? AND user_low_id > ?`+direction+`
			 ORDER BY user_low_id LIMIT ?)
		) r JOIN users u ON u.id = r.peer_id
		LEFT JOIN user_profiles p ON p.user_id = u.id
		ORDER BY r.peer_id LIMIT ?`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	contacts := []Contact{}
	for rows.Next() {
		var c Contact
		if err := rows.Scan(&c.PeerID, &c.Profile.UID, &c.Profile.Nickname, &c.Profile.AvatarKey, &c.State, &c.Version); err != nil {
			return nil, err
		}
		c.Incoming = view == "incoming"
		contacts = append(contacts, c)
	}
	return contacts, rows.Err()
}

func (s *Store) PendingContacts(ctx context.Context, uid string) (int, error) {
	actorID, err := s.contactUserID(ctx, uid)
	if err != nil {
		return 0, err
	}
	var count int
	err = s.db.GetContext(ctx, &count, `SELECT
		(SELECT COUNT(*) FROM user_contacts WHERE user_low_id = ? AND state = 'pending' AND requester_id <> ?) +
		(SELECT COUNT(*) FROM user_contacts WHERE user_high_id = ? AND state = 'pending' AND requester_id <> ?)`,
		actorID, actorID, actorID, actorID)
	return count, err
}
