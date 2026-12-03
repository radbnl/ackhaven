package store

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"strings"

	"golang.org/x/crypto/bcrypt"
)

const (
	RoleAdmin  = "admin"
	RoleViewer = "viewer"
)

var (
	ErrLastAdmin    = errors.New("at least one enabled administrator is required")
	ErrInvalidUser  = errors.New("invalid username, role or password hash")
	ErrUserTaken    = errors.New("username already in use")
	usernamePattern = regexp.MustCompile(`^[a-z0-9][a-z0-9._-]{0,63}$`)
)

type User struct {
	ID       int64
	Username string
	Role     string
	Enabled  bool
	Version  int64
}

func canonicalUsername(name string) string { return strings.ToLower(strings.TrimSpace(name)) }
func validRole(role string) bool           { return role == RoleAdmin || role == RoleViewer }
func validHash(hash string) bool           { _, err := bcrypt.Cost([]byte(hash)); return err == nil }

// BootstrapAdmin imports the configured password once. Restarting never resets an existing account.
func (s *Store) BootstrapAdmin(ctx context.Context, hash string) error {
	if !validHash(hash) {
		return ErrInvalidUser
	}
	_, err := s.w.ExecContext(ctx, `INSERT INTO users(username,password_hash,role) SELECT 'admin',?,'admin' WHERE NOT EXISTS(SELECT 1 FROM users)`, hash)
	return err
}

func (s *Store) ListUsers(ctx context.Context) ([]User, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT id,username,role,enabled,version FROM users ORDER BY username`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var users []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Username, &u.Role, &u.Enabled, &u.Version); err != nil {
			return nil, err
		}
		users = append(users, u)
	}
	return users, rows.Err()
}

func (s *Store) LoginUser(ctx context.Context, name string) (User, string, error) {
	var u User
	var hash string
	err := s.r.QueryRowContext(ctx, `SELECT id,username,role,enabled,version,password_hash FROM users WHERE username=? AND enabled=1 AND role IN ('admin','viewer')`, canonicalUsername(name)).Scan(&u.ID, &u.Username, &u.Role, &u.Enabled, &u.Version, &hash)
	if errors.Is(err, sql.ErrNoRows) {
		return u, "", ErrNotFound
	}
	return u, hash, err
}

func userAudit(ctx context.Context, tx *sql.Tx, a []Audit) error {
	for _, entry := range a {
		if err := insertAudit(ctx, tx, entry, 0); err != nil {
			return err
		}
	}
	return nil
}

func (s *Store) CreateUser(ctx context.Context, name, hash, role string, a ...Audit) error {
	name = canonicalUsername(name)
	if !usernamePattern.MatchString(name) || !validHash(hash) || !validRole(role) {
		return ErrInvalidUser
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `INSERT INTO users(username,password_hash,role) VALUES(?,?,?) ON CONFLICT(username) DO NOTHING`, name, hash, role)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrUserTaken
		}
		return userAudit(ctx, tx, a)
	})
}

// All credential and access changes increment the version checked by Session on every request.
func (s *Store) updateUser(ctx context.Context, id int64, query string, value any, a []Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, query, value, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		var haveAdmin bool
		if err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM users WHERE role='admin' AND enabled=1)`).Scan(&haveAdmin); err != nil {
			return err
		}
		if !haveAdmin {
			return ErrLastAdmin
		}
		return userAudit(ctx, tx, a)
	})
}

func (s *Store) SetUserRole(ctx context.Context, id int64, role string, a ...Audit) error {
	if !validRole(role) {
		return ErrInvalidUser
	}
	return s.updateUser(ctx, id, `UPDATE users SET role=?1,version=version+(role<>?1) WHERE id=?2`, role, a)
}

func (s *Store) SetUserEnabled(ctx context.Context, id int64, enabled bool, a ...Audit) error {
	return s.updateUser(ctx, id, `UPDATE users SET enabled=?1,version=version+(enabled<>?1) WHERE id=?2`, enabled, a)
}

func (s *Store) ResetUserPassword(ctx context.Context, id int64, hash string, a ...Audit) error {
	if !validHash(hash) {
		return ErrInvalidUser
	}
	return s.updateUser(ctx, id, `UPDATE users SET password_hash=?,version=version+1 WHERE id=?`, hash, a)
}

func (s *Store) ResetAdmin(ctx context.Context, name string, hash []byte, a Audit) error {
	if !validHash(string(hash)) {
		return ErrInvalidUser
	}
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `UPDATE users SET enabled=1,password_hash=?,version=version+1 WHERE username=? AND role='admin'`, string(hash), canonicalUsername(name))
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 0)
	})
}
