package store

import (
	"context"
	"database/sql"
	"errors"
)

// Endpoint is an extra target of a source.
type Endpoint struct {
	ID          int64
	SourceID    int64
	Name        string
	Target      string
	EventFilter string
	Enabled     bool
}

// Alias is an extra webhook URL name that leads to a source.
type Alias struct {
	ID       int64
	SourceID int64
	Name     string
}

func (s *Store) ListEndpoints(ctx context.Context) ([]Endpoint, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT id, source_id, name, target, event_filter, enabled FROM endpoints ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Endpoint
	for rows.Next() {
		var e Endpoint
		var enabled int
		if err := rows.Scan(&e.ID, &e.SourceID, &e.Name, &e.Target, &e.EventFilter, &enabled); err != nil {
			return nil, err
		}
		e.Enabled = enabled != 0
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *Store) AddEndpoint(ctx context.Context, e *Endpoint, now int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `INSERT INTO endpoints (source_id, name, target, event_filter, enabled, created_at)
			SELECT ?, ?, ?, ?, 1, ? WHERE EXISTS (SELECT 1 FROM sources WHERE id = ?)`,
			e.SourceID, e.Name, e.Target, e.EventFilter, now, e.SourceID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		e.ID, _ = res.LastInsertId()
		e.Enabled = true
		return insertAudit(ctx, tx, a, 1)
	})
}

// DeleteEndpoint removes an extra target unless events for it are still pending.
func (s *Store) DeleteEndpoint(ctx context.Context, id int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var pending int64
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM events WHERE endpoint_id = ? AND status = 'pending'`, id).Scan(&pending); err != nil {
			return err
		}
		if pending > 0 {
			return ErrHasPending
		}
		res, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE id = ?`, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

func (s *Store) SetEndpointEnabled(ctx context.Context, id int64, enabled bool, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		v := 0
		if enabled {
			v = 1
		}
		res, err := tx.ExecContext(ctx, `UPDATE endpoints SET enabled = ? WHERE id = ?`, v, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

func (s *Store) ListAliases(ctx context.Context) ([]Alias, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT id, source_id, name FROM aliases ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Alias
	for rows.Next() {
		var a Alias
		if err := rows.Scan(&a.ID, &a.SourceID, &a.Name); err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}

func (s *Store) AddAlias(ctx context.Context, al *Alias, now int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var exists int
		err := tx.QueryRowContext(ctx, `SELECT 1 FROM sources WHERE name = ? UNION ALL SELECT 1 FROM aliases WHERE name = ?`, al.Name, al.Name).Scan(&exists)
		if err == nil {
			return ErrNameTaken
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO aliases (source_id, name, created_at)
			SELECT ?, ?, ? WHERE EXISTS (SELECT 1 FROM sources WHERE id = ?)`, al.SourceID, al.Name, now, al.SourceID)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		al.ID, _ = res.LastInsertId()
		return insertAudit(ctx, tx, a, 1)
	})
}

func (s *Store) DeleteAlias(ctx context.Context, id int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM aliases WHERE id = ?`, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}
