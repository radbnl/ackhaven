// Package store is the only package that talks SQL. Every statement is
// parameterised; table and column names only ever come from the constants in
// this package.
package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
	"modernc.org/sqlite/vfs/xts"
)

var (
	ErrNotFound     = errors.New("not found")
	ErrNameTaken    = errors.New("a source with this name already exists")
	ErrHasPending   = errors.New("the source still has pending events")
	ErrRouteChanged = errors.New("destination changed during intake; retry later")
)

// Store holds two handles on the same file: one connection for all writes
// (so writers queue in Go instead of failing with SQLITE_BUSY) and a small
// read-only pool.
type Store struct {
	w      *sql.DB
	r      *sql.DB
	cipher io.Closer
}

type column struct{ name, ddl string }

type table struct {
	name    string
	columns []column
	indexes []string
}

// Every ddl below is also valid in ALTER TABLE ... ADD COLUMN, so a missing
// column in an older database can be added at startup.
var schema = []table{
	{
		name: "events",
		columns: []column{
			{"source", "TEXT NOT NULL DEFAULT ''"},
			{"event_id", "TEXT NOT NULL DEFAULT ''"},
			{"received_at", "INTEGER NOT NULL DEFAULT 0"},
			{"received_at_ms", "INTEGER"},
			{"first_sent_at_ms", "INTEGER"},
			{"method", "TEXT NOT NULL DEFAULT 'POST'"},
			{"path", "TEXT NOT NULL DEFAULT ''"},
			{"query", "TEXT NOT NULL DEFAULT ''"},
			{"headers", "TEXT"},
			{"body", "BLOB"},
			{"status", "TEXT NOT NULL DEFAULT 'pending'"},
			{"attempts", "INTEGER NOT NULL DEFAULT 0"},
			{"next_attempt_at", "INTEGER"},
			{"locked_until", "INTEGER NOT NULL DEFAULT 0"},
			{"delivered_at", "INTEGER"},
			{"last_error", "TEXT"},
			{"event_type", "TEXT NOT NULL DEFAULT ''"},
			{"endpoint_id", "INTEGER NOT NULL DEFAULT 0"},
			{"receipt_id", "INTEGER"},
			{"acknowledged_at", "INTEGER"},
			{"last_duration_ms", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{
			"CREATE UNIQUE INDEX IF NOT EXISTS events_delivery_key ON events (source, event_id, endpoint_id)",
			"CREATE INDEX IF NOT EXISTS events_queue_head ON events(source, status, COALESCE(endpoint_id, 0), id)",
			"CREATE INDEX IF NOT EXISTS events_received_at ON events(received_at)",
			"CREATE INDEX IF NOT EXISTS events_status_next_attempt ON events (status, next_attempt_at)",
			"CREATE INDEX IF NOT EXISTS events_source_status_id ON events (source, status, id)",
			"CREATE INDEX IF NOT EXISTS events_receipt ON events (COALESCE(receipt_id, id))",
		},
	},
	{
		name: "queue_samples",
		columns: []column{
			{"sampled_at", "INTEGER NOT NULL DEFAULT 0"}, {"pending", "INTEGER NOT NULL DEFAULT 0"},
			{"active_slots", "INTEGER NOT NULL DEFAULT 0"}, {"endpoint_wait", "INTEGER NOT NULL DEFAULT 0"},
			{"global_wait", "INTEGER NOT NULL DEFAULT 0"}, {"scheduled_retry", "INTEGER NOT NULL DEFAULT 0"},
			{"held", "INTEGER NOT NULL DEFAULT 0"}, {"oldest_age", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{"CREATE UNIQUE INDEX IF NOT EXISTS queue_samples_at ON queue_samples(sampled_at)"},
	},
	{
		name: "sources",
		columns: []column{
			{"name", "TEXT NOT NULL DEFAULT ''"},
			{"target", "TEXT NOT NULL DEFAULT ''"},
			{"mode", "TEXT NOT NULL DEFAULT 'queue'"},
			{"methods", "TEXT NOT NULL DEFAULT 'GET,POST,PUT,PATCH,DELETE'"},
			{"id_header", "TEXT NOT NULL DEFAULT ''"},
			{"response_status", "INTEGER NOT NULL DEFAULT 0"},
			{"response_body", "TEXT NOT NULL DEFAULT ''"},
			{"response_content_type", "TEXT NOT NULL DEFAULT ''"},
			{"verify_type", "TEXT NOT NULL DEFAULT ''"},
			{"verify_header", "TEXT NOT NULL DEFAULT ''"},
			{"verify_secret", "TEXT NOT NULL DEFAULT ''"},
			{"verify_encoding", "TEXT NOT NULL DEFAULT ''"},
			{"verify_prefix", "TEXT NOT NULL DEFAULT ''"},
			{"mirror_target", "TEXT NOT NULL DEFAULT ''"},
			{"mirror_until", "INTEGER NOT NULL DEFAULT 0"},
			{"mirror_timeout", "TEXT NOT NULL DEFAULT '5s'"},
			{"enabled", "INTEGER NOT NULL DEFAULT 1"},
			{"paused", "INTEGER NOT NULL DEFAULT 0"},
			{"event_field", "TEXT NOT NULL DEFAULT ''"},
			{"event_filter", "TEXT NOT NULL DEFAULT ''"},
			{"concurrency", "INTEGER NOT NULL DEFAULT 1"},
			{"created_at", "INTEGER NOT NULL DEFAULT 0"},
			{"updated_at", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{
			"CREATE UNIQUE INDEX IF NOT EXISTS sources_name ON sources (name)",
		},
	},
	{
		// Extra targets of a source. Each has its own queue: events for it are
		// rows in events with this id in endpoint_id.
		name: "endpoints",
		columns: []column{
			{"source_id", "INTEGER NOT NULL DEFAULT 0"},
			{"name", "TEXT NOT NULL DEFAULT ''"},
			{"target", "TEXT NOT NULL DEFAULT ''"},
			{"event_filter", "TEXT NOT NULL DEFAULT ''"},
			{"enabled", "INTEGER NOT NULL DEFAULT 1"},
			{"created_at", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{"CREATE INDEX IF NOT EXISTS endpoints_source ON endpoints (source_id)"},
	},
	{
		// Extra webhook URLs that lead to the same source.
		name: "aliases",
		columns: []column{
			{"source_id", "INTEGER NOT NULL DEFAULT 0"},
			{"name", "TEXT NOT NULL DEFAULT ''"},
			{"created_at", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{"CREATE UNIQUE INDEX IF NOT EXISTS aliases_name ON aliases (name)"},
	},
	{
		name: "mirror_log",
		columns: []column{
			{"event_id", "TEXT NOT NULL DEFAULT ''"},
			{"source", "TEXT NOT NULL DEFAULT ''"},
			{"at", "INTEGER NOT NULL DEFAULT 0"},
			{"status_code", "INTEGER NOT NULL DEFAULT 0"},
			{"duration_ms", "INTEGER NOT NULL DEFAULT 0"},
			{"error", "TEXT NOT NULL DEFAULT ''"},
		},
		indexes: []string{
			"CREATE INDEX IF NOT EXISTS mirror_log_at ON mirror_log (at)",
			"CREATE INDEX IF NOT EXISTS mirror_log_source_event ON mirror_log (source, event_id)",
		},
	},
	{
		// event_id holds events.id (the N of `relay send --id=N`): the textual
		// event ID is only unique within a source and this table has no source.
		name: "debug_log",
		columns: []column{
			{"event_id", "INTEGER NOT NULL DEFAULT 0"},
			{"at", "INTEGER NOT NULL DEFAULT 0"},
			{"url", "TEXT NOT NULL DEFAULT ''"},
			{"status_code", "INTEGER NOT NULL DEFAULT 0"},
			{"duration_ms", "INTEGER NOT NULL DEFAULT 0"},
			{"error", "TEXT NOT NULL DEFAULT ''"},
		},
		indexes: []string{
			"CREATE INDEX IF NOT EXISTS debug_log_event ON debug_log (event_id)",
			"CREATE INDEX IF NOT EXISTS debug_log_at ON debug_log (at)",
		},
	},
	{
		name: "users",
		columns: []column{
			{"username", "TEXT NOT NULL DEFAULT ''"},
			{"password_hash", "TEXT NOT NULL DEFAULT ''"},
			{"role", "TEXT NOT NULL DEFAULT 'viewer'"},
			{"enabled", "INTEGER NOT NULL DEFAULT 1"},
			{"version", "INTEGER NOT NULL DEFAULT 1"},
		},
		indexes: []string{"CREATE UNIQUE INDEX IF NOT EXISTS users_username ON users(username)"},
	},
	{
		// Admin sessions. Only a hash of the cookie value is stored, so the
		// database alone is not enough to take over a session.
		name: "sessions",
		columns: []column{
			{"user_id", "INTEGER NOT NULL DEFAULT 0"},
			{"user_version", "INTEGER NOT NULL DEFAULT 0"},
			{"token_hash", "TEXT NOT NULL DEFAULT ''"},
			{"csrf", "TEXT NOT NULL DEFAULT ''"},
			{"expires_at", "INTEGER NOT NULL DEFAULT 0"},
		},
		indexes: []string{
			"CREATE UNIQUE INDEX IF NOT EXISTS sessions_token_hash ON sessions (token_hash)",
		},
	},
	{
		name: "audit_log",
		columns: []column{
			{"at", "INTEGER NOT NULL DEFAULT 0"},
			{"ip", "TEXT NOT NULL DEFAULT ''"},
			{"action", "TEXT NOT NULL DEFAULT ''"},
			{"source", "TEXT NOT NULL DEFAULT ''"},
			{"details", "TEXT NOT NULL DEFAULT ''"},
		},
		indexes: []string{
			"CREATE INDEX IF NOT EXISTS audit_log_at ON audit_log (at)",
		},
	},
}

// databaseURI quotes the filename separately from SQLite options (including
// names with spaces, percent signs or fragments on any supported platform).
func databaseURI(path string) (*url.URL, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return nil, err
	}
	name := filepath.ToSlash(absolute)
	if filepath.VolumeName(absolute) != "" && name[0] != '/' {
		name = "/" + name
	}
	return &url.URL{Scheme: "file", Path: name}, nil
}

// Open opens (and if needed creates) the database and brings the schema up
// to date.
func Open(ctx context.Context, path string, key []byte) (*Store, error) {
	if path == "" {
		return nil, errors.New("db_path is empty")
	}
	uri, err := databaseURI(path)
	if err != nil {
		return nil, err
	}
	s := &Store{}
	mode, sync := "wal", 2
	options := url.Values{}
	if len(key) > 0 {
		name, closer, err := xts.Register("", key)
		if err != nil {
			return nil, err
		}
		s.cipher = closer
		options.Set("vfs", name)
		// The cipher supports rollback journals. EXTRA also syncs the
		// directory after journal deletion before a commit is acknowledged.
		mode, sync = "delete", 3
	}
	opened := false
	defer func() {
		if !opened {
			s.Close()
		}
	}()
	options.Add("_pragma", "busy_timeout(5000)")
	options.Add("_pragma", "journal_mode("+mode+")")
	options.Add("_pragma", fmt.Sprintf("synchronous(%d)", sync))
	uri.RawQuery = options.Encode()
	// SQLite uses the database permissions for its journal files too.
	// Create new files privately and leave existing files alone:
	// opening and closing it here would drop the POSIX locks that other
	// SQLite connections in this process hold on it.
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0o600)
	switch {
	case err == nil:
		f.Close()
	case !errors.Is(err, os.ErrExist):
		return nil, fmt.Errorf("cannot create database %s: %w", path, err)
	}

	w, err := sql.Open("sqlite", uri.String()+"&_txlock=immediate")
	if err != nil {
		return nil, fmt.Errorf("cannot open database %s: %w", path, err)
	}
	w.SetMaxOpenConns(1)
	s.w = w
	if err := s.checkPragmas(ctx, mode, sync); err != nil {
		var sqliteErr *sqlite.Error
		if errors.As(err, &sqliteErr) && sqliteErr.Code() == sqlite3.SQLITE_NOTADB {
			return nil, fmt.Errorf("cannot read database %s: check the encryption key and file format (use encrypt-db to convert a plaintext queue): %w", path, err)
		}
		return nil, fmt.Errorf("database %s: %w", path, err)
	}
	if err := s.migrate(ctx); err != nil {
		return nil, fmt.Errorf("database %s: %w", path, err)
	}
	r, err := sql.Open("sqlite", uri.String()+"&_pragma=query_only(1)")
	if err != nil {
		return nil, fmt.Errorf("cannot open database %s: %w", path, err)
	}
	r.SetMaxOpenConns(4)
	s.r = r
	if err := r.PingContext(ctx); err != nil {
		return nil, fmt.Errorf("cannot read database %s: %w", path, err)
	}
	opened = true
	return s, nil
}

// Close releases the cipher registration after every SQLite handle is closed.
func (s *Store) Close() error {
	var err error
	if s.r != nil {
		err = s.r.Close()
	}
	if s.w != nil {
		err = errors.Join(err, s.w.Close())
	}
	if s.cipher != nil {
		err = errors.Join(err, s.cipher.Close())
	}
	return err
}

func (s *Store) checkPragmas(ctx context.Context, wantMode string, wantSync int) error {
	var mode string
	if err := s.w.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
		return fmt.Errorf("cannot read journal_mode: %w", err)
	}
	if !strings.EqualFold(mode, wantMode) {
		return fmt.Errorf("expected journal_mode %q, got %q", wantMode, mode)
	}
	var sync int
	if err := s.w.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&sync); err != nil {
		return fmt.Errorf("cannot read synchronous: %w", err)
	}
	if sync != wantSync {
		return fmt.Errorf("synchronous is %d instead of %d", sync, wantSync)
	}
	var busy int
	if err := s.w.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
		return fmt.Errorf("cannot read busy_timeout: %w", err)
	}
	if busy != 5000 {
		return fmt.Errorf("busy_timeout is %d instead of 5000", busy)
	}
	return nil
}

func (s *Store) migrate(ctx context.Context) error {
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		for _, t := range schema {
			defs := []string{"id INTEGER PRIMARY KEY AUTOINCREMENT"}
			for _, c := range t.columns {
				defs = append(defs, c.name+" "+c.ddl)
			}
			if _, err := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS "+t.name+" ("+strings.Join(defs, ", ")+")"); err != nil {
				return fmt.Errorf("create table %s: %w", t.name, err)
			}
			existing, err := columnNames(ctx, tx, t.name)
			if err != nil {
				return fmt.Errorf("read table %s: %w", t.name, err)
			}
			for _, c := range t.columns {
				if existing[c.name] {
					continue
				}
				if _, err := tx.ExecContext(ctx, "ALTER TABLE "+t.name+" ADD COLUMN "+c.name+" "+c.ddl); err != nil {
					return fmt.Errorf("add column %s.%s: %w", t.name, c.name, err)
				}
			}
			if t.name == "events" && !existing["receipt_id"] {
				if err := groupLegacyDeliveries(ctx, tx); err != nil {
					return fmt.Errorf("group existing webhook deliveries: %w", err)
				}
			}
			for _, idx := range t.indexes {
				if _, err := tx.ExecContext(ctx, idx); err != nil {
					return fmt.Errorf("create index on %s (does the table contain duplicate rows?): %w", t.name, err)
				}
			}
		}
		// Releases before endpoint-aware deduplication used either of these
		// two names for the unique index on (source, event_id).
		for _, stmt := range []string{"DROP INDEX IF EXISTS events_source_event_id", "DROP INDEX IF EXISTS idx_events_unique"} {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return err
			}
		}
		if _, err := tx.ExecContext(ctx, "CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL DEFAULT '')"); err != nil {
			return fmt.Errorf("create meta table: %w", err)
		}
		return installQueueAccounting(ctx, tx)
	})
	if err != nil {
		return err
	}
	return s.selfTest(ctx)
}

func columnNames(ctx context.Context, tx *sql.Tx, tableName string) (map[string]bool, error) {
	rows, err := tx.QueryContext(ctx, "SELECT name FROM pragma_table_info(?)", tableName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	names := map[string]bool{}
	for rows.Next() {
		var n string
		if err := rows.Scan(&n); err != nil {
			return nil, err
		}
		names[strings.ToLower(n)] = true
	}
	return names, rows.Err()
}

// selfTest proves at startup that an event can be stored in this (possibly
// pre-existing) table, instead of finding out at the first webhook.
func (s *Store) selfTest(ctx context.Context) error {
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `INSERT INTO events
		(source, event_id, received_at, method, path, query, headers, body, status, attempts, next_attempt_at, locked_until)
		VALUES ('', ?, 0, 'POST', '', '', '{}', x'', 'pending', 0, 0, 0)
		ON CONFLICT(source, event_id, endpoint_id) DO NOTHING`, "relay-selftest")
	if err != nil {
		return fmt.Errorf("the events table is unusable (test insert failed): %w", err)
	}
	return nil
}

// writeTx runs fn in one write transaction. fn must only use tx: calling the
// store from inside would wait forever for the single write connection.
func (s *Store) writeTx(ctx context.Context, fn func(tx *sql.Tx) error) error {
	tx, err := s.w.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	if err := fn(tx); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

// ProbeWritable performs one small real write; /health uses it.
func (s *Store) ProbeWritable(ctx context.Context, now int64) error {
	_, err := s.w.ExecContext(ctx,
		`INSERT INTO meta (key, value) VALUES ('health_probe', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`,
		fmt.Sprint(now))
	return err
}

func metaGet(ctx context.Context, tx *sql.Tx, key string) (string, error) {
	var v string
	err := tx.QueryRowContext(ctx, `SELECT value FROM meta WHERE key = ?`, key).Scan(&v)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	return v, err
}

func metaSet(ctx context.Context, tx *sql.Tx, key, value string) error {
	_, err := tx.ExecContext(ctx,
		`INSERT INTO meta (key, value) VALUES (?, ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value`, key, value)
	return err
}
