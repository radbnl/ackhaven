package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"
	"time"

	"modernc.org/sqlite"
	sqlite3 "modernc.org/sqlite/lib"
)

// DeliveryLease prevents two servers from running workers on the same local
// database. A separate SQLite file leaves the event database available to the
// CLI and its writer. SQLite and the OS release this lock on process exit.
type DeliveryLease struct {
	db   *sql.DB
	conn *sql.Conn
}

func AcquireDeliveryLease(dbPath string) (*DeliveryLease, error) {
	path, err := filepath.EvalSymlinks(dbPath)
	if err != nil {
		return nil, fmt.Errorf("resolve queue database: %w", err)
	}
	dsn, err := databaseURI(path + ".serve-lock")
	if err != nil {
		return nil, err
	}
	db, err := sql.Open("sqlite", dsn.String()+"?_pragma=busy_timeout(0)")
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	conn, err := db.Conn(ctx)
	if err == nil {
		// Hold this dedicated connection for the entire worker lifetime.
		_, err = conn.ExecContext(ctx, "BEGIN IMMEDIATE")
	}
	if err != nil {
		if conn != nil {
			conn.Close()
		}
		db.Close()
		var e *sqlite.Error
		if errors.As(err, &e) && (e.Code()&255 == sqlite3.SQLITE_BUSY || e.Code()&255 == sqlite3.SQLITE_LOCKED) {
			return nil, errors.New("another Ackhaven server already owns this queue")
		}
		return nil, fmt.Errorf("lock delivery queue: %w", err)
	}
	return &DeliveryLease{db: db, conn: conn}, nil
}

func (l *DeliveryLease) Close() error {
	_, err := l.conn.ExecContext(context.Background(), "ROLLBACK")
	return errors.Join(err, l.conn.Close(), l.db.Close())
}
