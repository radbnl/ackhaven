package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
)

// Source is one row of the sources table. VerifySecretEnc is the encrypted
// secret; the plain value never reaches this package.
type Source struct {
	ID                  int64
	Name                string
	Target              string
	Mode                string
	Methods             []string
	IDHeader            string
	ResponseStatus      int
	ResponseBody        string
	ResponseContentType string
	VerifyType          string
	VerifyHeader        string
	VerifySecretEnc     string
	VerifyEncoding      string
	VerifyPrefix        string
	MirrorTarget        string
	MirrorUntil         int64
	MirrorTimeout       time.Duration
	Enabled             bool
	Paused              bool   // keeps receiving and storing, but does not deliver
	EventField          string // where the event type is: a JSON path ("event") or "header:Name"
	Concurrency         int    // deliveries under way at the same time per queue; 1 keeps strict order
	EventFilter         string // types the main target accepts, e.g. "orders.*, receipts.completed"; empty: all
	CreatedAt           int64
	UpdatedAt           int64
}

const (
	ModeQueue       = "queue"
	ModePassthrough = "passthrough"

	DefaultMirrorTimeout = 5 * time.Second
)

const sourceCols = `id, name, target, mode, methods, id_header, response_status, response_body, response_content_type,
	verify_type, verify_header, verify_secret, verify_encoding, verify_prefix, mirror_target, mirror_until,
	mirror_timeout, enabled, created_at, updated_at, paused, event_field, event_filter, concurrency`

func scanSource(row scanner) (*Source, error) {
	var src Source
	var methods, mirrorTimeout string
	var enabled, paused int
	err := row.Scan(&src.ID, &src.Name, &src.Target, &src.Mode, &methods, &src.IDHeader, &src.ResponseStatus,
		&src.ResponseBody, &src.ResponseContentType, &src.VerifyType, &src.VerifyHeader, &src.VerifySecretEnc,
		&src.VerifyEncoding, &src.VerifyPrefix, &src.MirrorTarget, &src.MirrorUntil, &mirrorTimeout, &enabled,
		&src.CreatedAt, &src.UpdatedAt, &paused, &src.EventField, &src.EventFilter, &src.Concurrency)
	if err != nil {
		return nil, err
	}
	for _, m := range strings.Split(methods, ",") {
		if m = strings.ToUpper(strings.TrimSpace(m)); m != "" {
			src.Methods = append(src.Methods, m)
		}
	}
	if d, err := time.ParseDuration(mirrorTimeout); err == nil && d > 0 {
		src.MirrorTimeout = d
	} else {
		src.MirrorTimeout = DefaultMirrorTimeout
	}
	src.Enabled = enabled != 0
	src.Paused = paused != 0
	src.Concurrency = max(src.Concurrency, 1)
	return &src, nil
}

func sourceArgs(src *Source) []any {
	timeout := src.MirrorTimeout
	if timeout <= 0 {
		timeout = DefaultMirrorTimeout
	}
	enabled := 0
	if src.Enabled {
		enabled = 1
	}
	return []any{src.Target, src.Mode, strings.Join(src.Methods, ","), src.IDHeader, src.ResponseStatus,
		src.ResponseBody, src.ResponseContentType, src.VerifyType, src.VerifyHeader, src.VerifySecretEnc,
		src.VerifyEncoding, src.VerifyPrefix, src.MirrorTarget, src.MirrorUntil, timeout.String(), enabled,
		src.EventField, src.EventFilter, max(src.Concurrency, 1)}
}

func (s *Store) ListSources(ctx context.Context) ([]*Source, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT `+sourceCols+` FROM sources ORDER BY name`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Source
	for rows.Next() {
		src, err := scanSource(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, src)
	}
	return out, rows.Err()
}

func insertSource(ctx context.Context, tx *sql.Tx, src *Source) error {
	var exists int
	err := tx.QueryRowContext(ctx, `SELECT 1 FROM sources WHERE name = ? UNION ALL SELECT 1 FROM aliases WHERE name = ?`, src.Name, src.Name).Scan(&exists)
	if err == nil {
		return ErrNameTaken
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	args := append([]any{src.Name}, sourceArgs(src)...)
	args = append(args, src.CreatedAt, src.UpdatedAt)
	res, err := tx.ExecContext(ctx, `INSERT INTO sources
		(name, target, mode, methods, id_header, response_status, response_body, response_content_type,
		 verify_type, verify_header, verify_secret, verify_encoding, verify_prefix, mirror_target, mirror_until,
		 mirror_timeout, enabled, event_field, event_filter, concurrency, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`, args...)
	if err != nil {
		return err
	}
	src.ID, _ = res.LastInsertId()
	return nil
}

func (s *Store) CreateSource(ctx context.Context, src *Source, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		if err := insertSource(ctx, tx, src); err != nil {
			return err
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

// UpdateSource writes every editable field except the name, which only
// RenameSource changes.
func (s *Store) UpdateSource(ctx context.Context, src *Source, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		args := append(sourceArgs(src), src.UpdatedAt, src.ID)
		res, err := tx.ExecContext(ctx, `UPDATE sources SET
			target = ?, mode = ?, methods = ?, id_header = ?, response_status = ?, response_body = ?,
			response_content_type = ?, verify_type = ?, verify_header = ?, verify_secret = ?, verify_encoding = ?,
			verify_prefix = ?, mirror_target = ?, mirror_until = ?, mirror_timeout = ?, enabled = ?, event_field = ?,
			event_filter = ?, concurrency = ?, updated_at = ?
			WHERE id = ?`, args...)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

func (s *Store) SetSourceEnabled(ctx context.Context, id int64, enabled bool, now int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		v := 0
		if enabled {
			v = 1
		}
		res, err := tx.ExecContext(ctx, `UPDATE sources SET enabled = ?, updated_at = ? WHERE id = ?`, v, now, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

// SetSourcePaused pauses or resumes delivery for a source.
func (s *Store) SetSourcePaused(ctx context.Context, id int64, paused bool, now int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		v := 0
		if paused {
			v = 1
		}
		res, err := tx.ExecContext(ctx, `UPDATE sources SET paused = ?, updated_at = ? WHERE id = ?`, v, now, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			return ErrNotFound
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

// RenameSource gives a source a new name and moves its events and mirror
// log along, all in one transaction. It returns the number of events moved.
func (s *Store) RenameSource(ctx context.Context, id int64, newName string, now int64, a Audit) (int64, error) {
	var moved int64
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		var oldName string
		err := tx.QueryRowContext(ctx, `SELECT name FROM sources WHERE id = ?`, id).Scan(&oldName)
		if errors.Is(err, sql.ErrNoRows) {
			return ErrNotFound
		}
		if err != nil {
			return err
		}
		var exists int
		err = tx.QueryRowContext(ctx, `SELECT 1 FROM sources WHERE name = ?`, newName).Scan(&exists)
		if err == nil {
			return ErrNameTaken
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE sources SET name = ?, updated_at = ? WHERE id = ?`, newName, now, id); err != nil {
			return err
		}
		res, err := tx.ExecContext(ctx, `UPDATE events SET source = ? WHERE source = ?`, newName, oldName)
		if err != nil {
			return err
		}
		moved, _ = res.RowsAffected()
		if _, err := tx.ExecContext(ctx, `UPDATE mirror_log SET source = ? WHERE source = ?`, newName, oldName); err != nil {
			return err
		}
		return insertAudit(ctx, tx, a, moved)
	})
	return moved, err
}

// DeleteSource removes a source unless it still has pending events. Its
// delivered and rejected events stay until the regular cleanup.
func (s *Store) DeleteSource(ctx context.Context, id int64, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx, `DELETE FROM sources WHERE id = ? AND NOT EXISTS (
			SELECT 1 FROM events WHERE events.source = sources.name AND events.status = 'pending')`, id)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n == 0 {
			var exists int
			err := tx.QueryRowContext(ctx, `SELECT 1 FROM sources WHERE id = ?`, id).Scan(&exists)
			if errors.Is(err, sql.ErrNoRows) {
				return ErrNotFound
			}
			if err != nil {
				return err
			}
			return ErrHasPending
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM endpoints WHERE source_id = ?`, id); err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `DELETE FROM aliases WHERE source_id = ?`, id); err != nil {
			return err
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

const metaSourcesImported = "sources_imported"

// ImportSources performs the one-time import from config.yaml: only into an
// empty table, and never a second time, even if every source is deleted
// later on.
func (s *Store) ImportSources(ctx context.Context, list []*Source, now int64, a Audit) (bool, error) {
	imported := false
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		done, err := metaGet(ctx, tx, metaSourcesImported)
		if err != nil || done != "" {
			return err
		}
		var count int64
		if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM sources`).Scan(&count); err != nil || count > 0 {
			return err
		}
		for _, src := range list {
			src.CreatedAt, src.UpdatedAt = now, now
			if err := insertSource(ctx, tx, src); err != nil {
				return err
			}
		}
		if err := metaSet(ctx, tx, metaSourcesImported, time.Unix(now, 0).UTC().Format(time.RFC3339)); err != nil {
			return err
		}
		imported = true
		return insertAudit(ctx, tx, a, int64(len(list)))
	})
	return imported, err
}
