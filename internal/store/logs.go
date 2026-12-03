package store

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// Audit is one line for audit_log. An empty Action means "write nothing".
// "{n}" in Details is replaced by the number of rows the action touched.
type Audit struct {
	At      int64
	IP      string
	Action  string
	Source  string
	Details string
}

type AuditEntry struct {
	ID      int64
	At      int64
	IP      string
	Action  string
	Source  string
	Details string
}

func insertAudit(ctx context.Context, tx *sql.Tx, a Audit, n int64) error {
	if a.Action == "" {
		return nil
	}
	details := strings.ReplaceAll(a.Details, "{n}", strconv.FormatInt(n, 10))
	_, err := tx.ExecContext(ctx, `INSERT INTO audit_log (at, ip, action, source, details) VALUES (?, ?, ?, ?, ?)`,
		a.At, a.IP, a.Action, a.Source, details)
	return err
}

func (s *Store) AddAudit(ctx context.Context, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error { return insertAudit(ctx, tx, a, 0) })
}

func (s *Store) ListAudit(ctx context.Context, limit int) ([]AuditEntry, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT id, at, ip, action, source, details FROM audit_log ORDER BY id DESC LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AuditEntry
	for rows.Next() {
		var e AuditEntry
		if err := rows.Scan(&e.ID, &e.At, &e.IP, &e.Action, &e.Source, &e.Details); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

type MirrorEntry struct {
	ID         int64
	EventID    string
	Source     string
	At         int64
	StatusCode int
	DurationMs int64
	Error      string
}

func (s *Store) AddMirrorLog(ctx context.Context, e MirrorEntry) error {
	_, err := s.w.ExecContext(ctx,
		`INSERT INTO mirror_log (event_id, source, at, status_code, duration_ms, error) VALUES (?, ?, ?, ?, ?, ?)`,
		e.EventID, e.Source, e.At, e.StatusCode, e.DurationMs, e.Error)
	return err
}

func (s *Store) ListMirrorLog(ctx context.Context, limit int) ([]MirrorEntry, error) {
	return s.queryMirror(ctx,
		`SELECT id, event_id, source, at, status_code, duration_ms, error FROM mirror_log ORDER BY id DESC LIMIT ?`, limit)
}

func (s *Store) MirrorLogFor(ctx context.Context, source, eventID string) ([]MirrorEntry, error) {
	return s.queryMirror(ctx,
		`SELECT id, event_id, source, at, status_code, duration_ms, error FROM mirror_log
		 WHERE source = ? AND event_id = ? ORDER BY id DESC`, source, eventID)
}

func (s *Store) queryMirror(ctx context.Context, q string, args ...any) ([]MirrorEntry, error) {
	rows, err := s.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []MirrorEntry
	for rows.Next() {
		var e MirrorEntry
		if err := rows.Scan(&e.ID, &e.EventID, &e.Source, &e.At, &e.StatusCode, &e.DurationMs, &e.Error); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

type MirrorCount struct{ OK, Failed int64 }

// MirrorCounts counts mirror results per source: 2xx is OK, the rest failed.
func (s *Store) MirrorCounts(ctx context.Context) (map[string]MirrorCount, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT source,
		SUM(CASE WHEN status_code BETWEEN 200 AND 299 AND error = '' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status_code BETWEEN 200 AND 299 AND error = '' THEN 0 ELSE 1 END)
		FROM mirror_log GROUP BY source`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]MirrorCount{}
	for rows.Next() {
		var source string
		var c MirrorCount
		if err := rows.Scan(&source, &c.OK, &c.Failed); err != nil {
			return nil, err
		}
		out[source] = c
	}
	return out, rows.Err()
}

type DebugEntry struct {
	ID         int64
	EventRowID int64
	At         int64
	URL        string
	StatusCode int
	DurationMs int64
	Error      string
}

// AddDebugLog records a manual send together with its audit line.
func (s *Store) AddDebugLog(ctx context.Context, e DebugEntry, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		_, err := tx.ExecContext(ctx,
			`INSERT INTO debug_log (event_id, at, url, status_code, duration_ms, error) VALUES (?, ?, ?, ?, ?, ?)`,
			e.EventRowID, e.At, e.URL, e.StatusCode, e.DurationMs, e.Error)
		if err != nil {
			return err
		}
		return insertAudit(ctx, tx, a, 1)
	})
}

func (s *Store) ListDebugLog(ctx context.Context, eventRowID int64) ([]DebugEntry, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT id, event_id, at, url, status_code, duration_ms, error FROM debug_log WHERE event_id = ? ORDER BY id DESC`,
		eventRowID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []DebugEntry
	for rows.Next() {
		var e DebugEntry
		if err := rows.Scan(&e.ID, &e.EventRowID, &e.At, &e.URL, &e.StatusCode, &e.DurationMs, &e.Error); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}
