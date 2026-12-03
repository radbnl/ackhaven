package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
)

// Pending limits account for payload, request metadata and a fixed allowance
// per delivery row. SQLite maintains the totals in the same writer transaction
// as intake, retries, source renames and retention.
var (
	ErrSourceCapacity = errors.New("source pending queue is full")
	ErrQueueCapacity  = errors.New("pending queue is full")
)

const chargeSQL = "512 + coalesce(length(body),0) + coalesce(length(cast(headers AS blob)),0) + coalesce(length(cast(query AS blob)),0) + coalesce(length(cast(path AS blob)),0) + coalesce(length(cast(event_id AS blob)),0)"

func installQueueAccounting(ctx context.Context, tx *sql.Tx) error {
	version, err := metaGet(ctx, tx, "queue_accounting_v1")
	if err != nil || version == "1" {
		return err
	}
	if _, err := tx.ExecContext(ctx, "CREATE TABLE queue_usage (source TEXT PRIMARY KEY, bytes INTEGER NOT NULL)"); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO queue_usage SELECT source, SUM("+chargeSQL+") FROM events WHERE status='pending' GROUP BY source"); err != nil {
		return err
	}
	// These identifiers and fragments are constants fixed by the schema.
	qualified := func(prefix string) string {
		return strings.NewReplacer("body", prefix+".body", "headers", prefix+".headers", "query", prefix+".query", "path", prefix+".path", "event_id", prefix+".event_id").Replace(chargeSQL)
	}
	add := "INSERT INTO queue_usage(source,bytes) VALUES(NEW.source," + qualified("NEW") + ") ON CONFLICT(source) DO UPDATE SET bytes=bytes+excluded.bytes;"
	remove := "UPDATE queue_usage SET bytes=bytes-(" + qualified("OLD") + ") WHERE source=OLD.source; DELETE FROM queue_usage WHERE source=OLD.source AND bytes=0;"
	for _, stmt := range []string{
		"CREATE TRIGGER quota_insert AFTER INSERT ON events WHEN NEW.status='pending' BEGIN " + add + " END",
		"CREATE TRIGGER quota_delete AFTER DELETE ON events WHEN OLD.status='pending' BEGIN " + remove + " END",
		"CREATE TRIGGER quota_leave AFTER UPDATE OF status,source ON events WHEN OLD.status='pending' AND (NEW.status IS NOT OLD.status OR NEW.source IS NOT OLD.source) BEGIN " + remove + " END",
		"CREATE TRIGGER quota_enter AFTER UPDATE OF status,source ON events WHEN NEW.status='pending' AND (NEW.status IS NOT OLD.status OR NEW.source IS NOT OLD.source) BEGIN " + add + " END",
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return metaSet(ctx, tx, "queue_accounting_v1", "1")
}

func checkQueueLimits(ctx context.Context, tx *sql.Tx, rows []*Event, perSource, total int64) error {
	var addition int64
	for _, ev := range rows {
		if ev.Status != "" && ev.Status != StatusPending {
			continue
		}
		headers, err := EncodeHeaders(ev.Headers)
		if err != nil {
			return err
		}
		addition += 512 + int64(len(ev.Body)) + int64(len(headers)) + int64(len(ev.Query)) + int64(len(ev.Path)) + int64(len(ev.EventID))
	}
	if addition == 0 {
		return nil
	}
	var sourceBytes, totalBytes int64
	err := tx.QueryRowContext(ctx, "SELECT COALESCE(SUM(CASE WHEN source=? THEN bytes ELSE 0 END),0), COALESCE(SUM(bytes),0) FROM queue_usage", rows[0].Source).Scan(&sourceBytes, &totalBytes)
	if err != nil {
		return err
	}
	if perSource > 0 && addition > perSource-sourceBytes {
		return ErrSourceCapacity
	}
	if total > 0 && addition > total-totalBytes {
		return ErrQueueCapacity
	}
	return nil
}
