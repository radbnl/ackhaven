package store

import (
	"context"
	"database/sql"
	"errors"
)

// SaveSession refuses to issue a session if the credentials changed after password verification.
func (s *Store) SaveSession(ctx context.Context, tokenHash, csrf string, expiresAt, now int64, user User) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		if _, err := tx.ExecContext(ctx, `DELETE FROM sessions WHERE expires_at<=? OR user_id=0`, now); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO sessions(token_hash,csrf,expires_at,user_id,user_version) SELECT ?,?,?,id,version FROM users WHERE id=? AND version=? AND enabled=1`, tokenHash, csrf, expiresAt, user.ID, user.Version)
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
		return nil
	})
}
func (s *Store) Session(ctx context.Context, tokenHash string, now int64) (u User, csrf string, err error) {
	err = s.r.QueryRowContext(ctx, `SELECT u.id,u.username,u.role,u.enabled,u.version,s.csrf FROM sessions s JOIN users u ON u.id=s.user_id AND u.version=s.user_version WHERE s.token_hash=? AND s.expires_at>? AND u.enabled=1 AND u.role IN ('admin','viewer')`, tokenHash, now).Scan(&u.ID, &u.Username, &u.Role, &u.Enabled, &u.Version, &csrf)
	if errors.Is(err, sql.ErrNoRows) {
		err = ErrNotFound
	}
	return
}
func (s *Store) DeleteSession(ctx context.Context, tokenHash string) error {
	_, err := s.w.ExecContext(ctx, `DELETE FROM sessions WHERE token_hash=?`, tokenHash)
	return err
}
