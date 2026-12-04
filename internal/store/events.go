package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	StatusPending   = "pending"
	StatusDelivered = "delivered"
	StatusRejected  = "rejected"
)

// HeaderSingleAttempt marks a stored event that gets exactly one delivery
// attempt (the test event of the admin interface). A sender cannot set it:
// the public listener never stores X-Relay-* headers.
const HeaderSingleAttempt = "x-relay-test"

// Event is one stored webhook. Timestamps are Unix seconds unless suffixed Ms.
type Event struct {
	ID             int64
	ReceiptID      int64 // shared by all retained deliveries of one incoming webhook
	Source         string
	EventID        string
	ReceivedAt     int64
	ReceivedAtMs   int64 // precise receipt time for new events
	FirstSentAtMs  int64 // first outbound request headers written for this destination
	Method         string
	Path           string            // raw sub-path: empty or starting with "/"
	Query          string            // raw query without "?"
	Headers        map[string]string // lower-case names
	Body           []byte
	BodySize       int64
	Status         string
	Attempts       int
	NextAttemptAt  int64
	DeliveredAt    int64
	AcknowledgedAt int64
	LastError      string
	EventType      string // read from the body or a header when the source says where; empty otherwise
	EndpointID     int64  // 0: the main target of the source
}

const FilteredReason = "not forwarded: no destination accepts this event type"
const legacyFilteredReason = "niet doorgestuurd: geen doel accepteert dit eventtype"

// Filtered reports whether the relay retained an event without a destination.
func (ev Event) Filtered() bool {
	return ev.Status == StatusRejected && (ev.LastError == FilteredReason || ev.LastError == legacyFilteredReason)
}

type InsertResult int

const (
	Inserted InsertResult = iota
	Duplicate
	SourceGone
)

const eventCols = `id, COALESCE(source, ''), COALESCE(event_id, ''), COALESCE(received_at, 0), COALESCE(method, ''),
	COALESCE(path, ''), COALESCE(query, ''), COALESCE(headers, ''), COALESCE(status, 'pending'), COALESCE(attempts, 0),
	COALESCE(next_attempt_at, 0), COALESCE(delivered_at, 0), COALESCE(last_error, ''),
	COALESCE(length(CAST(body AS BLOB)), 0), COALESCE(event_type, ''), COALESCE(endpoint_id, 0), COALESCE(acknowledged_at, 0),
	COALESCE(received_at_ms, 0), COALESCE(first_sent_at_ms, 0), ` + receiptKey

type scanner interface{ Scan(dest ...any) error }

func scanEvent(row scanner, extra ...any) (*Event, error) {
	var ev Event
	var headers string
	dest := []any{&ev.ID, &ev.Source, &ev.EventID, &ev.ReceivedAt, &ev.Method, &ev.Path, &ev.Query, &headers,
		&ev.Status, &ev.Attempts, &ev.NextAttemptAt, &ev.DeliveredAt, &ev.LastError, &ev.BodySize, &ev.EventType, &ev.EndpointID, &ev.AcknowledgedAt,
		&ev.ReceivedAtMs, &ev.FirstSentAtMs, &ev.ReceiptID}
	if err := row.Scan(append(dest, extra...)...); err != nil {
		return nil, err
	}
	ev.Headers = DecodeHeaders(headers)
	ev.normalizeRequest()
	return &ev, nil
}

func (ev *Event) normalizeRequest() {
	ev.Method = strings.ToUpper(strings.TrimSpace(ev.Method))
	if ev.Method == "" {
		ev.Method = "POST"
	}
	// Rows written by an older version may have stored these slightly differently.
	if ev.Path != "" && !strings.HasPrefix(ev.Path, "/") {
		ev.Path = "/" + ev.Path
	}
	ev.Query = strings.TrimPrefix(ev.Query, "?")
}

// EncodeHeaders stores headers as {"name": "value"} with lower-case names.
func EncodeHeaders(h map[string]string) (string, error) {
	if h == nil {
		h = map[string]string{}
	}
	b, err := json.Marshal(h)
	return string(b), err
}

// DecodeHeaders also accepts {"name": ["v1", "v2"]}, because the exact shape
// of rows in an existing database is not specified.
func DecodeHeaders(raw string) map[string]string {
	out := map[string]string{}
	if strings.TrimSpace(raw) == "" {
		return out
	}
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		return out
	}
	for k, v := range m {
		name := strings.ToLower(strings.TrimSpace(k))
		if name == "" {
			continue
		}
		var s string
		if json.Unmarshal(v, &s) == nil {
			out[name] = s
			continue
		}
		var list []string
		if json.Unmarshal(v, &list) == nil {
			out[name] = strings.Join(list, ", ")
			continue
		}
		var other any
		if json.Unmarshal(v, &other) == nil && other != nil {
			out[name] = fmt.Sprint(other)
		}
	}
	return out
}

// InsertEvent stores a new pending event. The insert only happens while the
// source row still exists under this name and is enabled, so an event can
// never end up under a name that was just changed, disabled or removed.
func (s *Store) InsertEvent(ctx context.Context, sourceID int64, ev *Event) (InsertResult, error) {
	return insertEvent(ctx, s.w, sourceID, ev, 0)
}

// InsertEvents stores one incoming request as several rows, one per target
// it has to go to, in a single transaction. The first row decides whether
// the request is new, a duplicate or for a source that is gone.
func (s *Store) InsertEvents(ctx context.Context, sourceID int64, evs []*Event) (InsertResult, error) {
	return s.InsertEventsLimited(ctx, sourceID, evs, 0, 0)
}

// InsertEventsLimited applies capacity limits to new public queue admissions.
// A previously accepted delivery can still acknowledge a sender retry at quota.
func (s *Store) InsertEventsLimited(ctx context.Context, sourceID int64, evs []*Event, perSource, total int64) (InsertResult, error) {
	if len(evs) == 0 {
		return 0, errors.New("empty delivery batch")
	}
	if perSource == 0 && total == 0 && len(evs) == 1 {
		return s.InsertEvent(ctx, sourceID, evs[0])
	}
	var result InsertResult
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		if perSource > 0 || total > 0 {
			if err := checkQueueLimits(ctx, tx, evs, perSource, total); err != nil {
				if !errors.Is(err, ErrSourceCapacity) && !errors.Is(err, ErrQueueCapacity) {
					return err
				}
				first := evs[0]
				existingErr := tx.QueryRowContext(ctx, "SELECT id FROM events WHERE source=? AND event_id=? AND endpoint_id=?", first.Source, first.EventID, first.EndpointID).Scan(&first.ID)
				if existingErr == nil {
					result = Duplicate
					return nil
				}
				if !errors.Is(existingErr, sql.ErrNoRows) {
					return existingErr
				}
				return err
			}
		}
		var receiptID int64
		for i, ev := range evs {
			r, err := insertEvent(ctx, tx, sourceID, ev, receiptID)
			if err != nil {
				return err
			}
			if i == 0 {
				if result = r; r != Inserted {
					return nil
				}
				receiptID = ev.ID
			}
		}
		return nil
	})
	return result, err
}

type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

func insertEvent(ctx context.Context, x execer, sourceID int64, ev *Event, receiptID int64) (InsertResult, error) {
	headers, err := EncodeHeaders(ev.Headers)
	if err != nil {
		return 0, err
	}
	body := ev.Body
	if body == nil {
		body = []byte{}
	}
	status := ev.Status
	if status == "" {
		status = StatusPending
	}
	var lastError any
	if ev.LastError != "" {
		lastError = ev.LastError
	}
	res, err := x.ExecContext(ctx, `INSERT INTO events
		(source, event_id, received_at, method, path, query, headers, body, status, attempts, next_attempt_at,
		 locked_until, last_error, event_type, endpoint_id, receipt_id, received_at_ms)
		SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, 0, ?, ?, ?, NULLIF(?, 0), NULLIF(?, 0)
		WHERE EXISTS (SELECT 1 FROM sources WHERE id = ? AND name = ? AND enabled = 1)
		AND (? = 0 OR EXISTS (SELECT 1 FROM endpoints WHERE id = ? AND source_id = ? AND enabled = 1))
		ON CONFLICT(source, event_id, endpoint_id) DO NOTHING`,
		ev.Source, ev.EventID, ev.ReceivedAt, ev.Method, ev.Path, ev.Query, headers, body, status, ev.ReceivedAt,
		lastError, ev.EventType, ev.EndpointID, receiptID, ev.ReceivedAtMs, sourceID, ev.Source, ev.EndpointID, ev.EndpointID, sourceID)
	if err != nil {
		return 0, err
	}
	if n, _ := res.RowsAffected(); n == 1 {
		ev.ID, _ = res.LastInsertId()
		ev.Status = status
		ev.NextAttemptAt = ev.ReceivedAt
		return Inserted, nil
	}
	var id int64
	err = x.QueryRowContext(ctx, `SELECT id FROM events WHERE source = ? AND event_id = ? AND endpoint_id = ?`, ev.Source, ev.EventID, ev.EndpointID).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		if ev.EndpointID != 0 {
			// Roll back the batch if a selected route disappeared before intake committed.
			return 0, ErrRouteChanged
		}
		return SourceGone, nil
	}
	if err != nil {
		return 0, err
	}
	ev.ID = id
	return Duplicate, nil
}

// Event returns one event. bodyLimit < 0 loads the whole body, otherwise at
// most bodyLimit bytes (0 = none); BodySize always holds the full size.
func (s *Store) Event(ctx context.Context, id int64, bodyLimit int) (*Event, error) {
	return readEvent(ctx, s.r, id, bodyLimit)
}

type eventReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func readEvent(ctx context.Context, db eventReader, id int64, bodyLimit int) (*Event, error) {
	q := `SELECT ` + eventCols + `, body FROM events WHERE id = ?`
	args := []any{id}
	if bodyLimit >= 0 {
		q = `SELECT ` + eventCols + `, substr(CAST(body AS BLOB), 1, ?) FROM events WHERE id = ?`
		args = []any{bodyLimit, id}
	}
	var body []byte
	ev, err := scanEvent(db.QueryRowContext(ctx, q, args...), &body)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	ev.Body = body
	return ev, nil
}

// HeadPending returns the oldest pending event of a source: the only event
// its deliverer may look at.
func (s *Store) HeadPending(ctx context.Context, source string, endpointID int64) (id, dueAt int64, ok bool, err error) {
	err = s.r.QueryRowContext(ctx,
		`SELECT id, COALESCE(next_attempt_at, 0) FROM events
		 WHERE source = ? AND status = 'pending' AND COALESCE(endpoint_id, 0) = ? ORDER BY id LIMIT 1`,
		source, endpointID).Scan(&id, &dueAt)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, 0, false, nil
	}
	if err != nil {
		return 0, 0, false, err
	}
	return id, dueAt, true, nil
}

// RecordFirstSend keeps the original dispatch time across retries and replays,
// even if an operator has changed the status while the request was in flight.
func (s *Store) RecordFirstSend(ctx context.Context, id, atMs int64) error {
	_, err := s.w.ExecContext(ctx, `UPDATE events SET first_sent_at_ms = ? WHERE id = ? AND first_sent_at_ms IS NULL`, atMs, id)
	return err
}

// The three outcome updates only touch a row that is still pending, so an
// action taken while an attempt was under way (reject, replay) is not undone.

func (s *Store) MarkDelivered(ctx context.Context, id int64, attempts int, now, durationMs int64) error {
	_, err := s.w.ExecContext(ctx,
		`UPDATE events SET status = 'delivered', attempts = ?, delivered_at = ?, last_error = NULL, locked_until = 0,
		 last_duration_ms = ? WHERE id = ? AND status = 'pending'`, attempts, now, durationMs, id)
	return err
}

func (s *Store) MarkRejected(ctx context.Context, id int64, attempts int, lastError string, durationMs int64) error {
	_, err := s.w.ExecContext(ctx,
		`UPDATE events SET status = 'rejected', attempts = ?, last_error = ?, locked_until = 0, last_duration_ms = ?
		 WHERE id = ? AND status = 'pending'`, attempts, lastError, durationMs, id)
	return err
}

func (s *Store) MarkRetry(ctx context.Context, id int64, attempts int, nextAttemptAt int64, lastError string, durationMs int64) error {
	_, err := s.w.ExecContext(ctx,
		`UPDATE events SET attempts = ?, next_attempt_at = ?, last_error = ?, locked_until = 0, last_duration_ms = ?
		 WHERE id = ? AND status = 'pending'`, attempts, nextAttemptAt, lastError, durationMs, id)
	return err
}

// RetryNow makes pending events due immediately; source "" means all.
func (s *Store) RetryNow(ctx context.Context, source string, now int64, a Audit) (int64, error) {
	var n int64
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		q := `UPDATE events SET next_attempt_at = ? WHERE status = 'pending'`
		args := []any{now}
		if source != "" {
			q += ` AND source = ?`
			args = append(args, source)
		}
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return insertAudit(ctx, tx, a, n)
	})
	return n, err
}

type ReplayFilter struct {
	ID     int64
	Source string
	Since  int64 // inclusive
	Until  int64 // exclusive
}

// Replay requeues matching rows whose source and destination still exist.
// A paused source or disabled destination can resume later.
func (s *Store) Replay(ctx context.Context, f ReplayFilter, now int64, a Audit) (int64, error) {
	if f.ID == 0 && f.Source == "" {
		return 0, errors.New("replay requires an event ID or source")
	}
	var n int64
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		q := `UPDATE events SET status = 'pending', attempts = 0, next_attempt_at = ?, last_error = NULL,
			delivered_at = NULL, acknowledged_at = NULL, locked_until = 0
			WHERE EXISTS (
				SELECT 1 FROM sources s WHERE s.name = events.source
				AND (COALESCE(events.endpoint_id, 0) = 0 OR EXISTS (
					SELECT 1 FROM endpoints ep WHERE ep.id = events.endpoint_id AND ep.source_id = s.id
				))
			)
			AND NOT (status = 'rejected' AND COALESCE(last_error, '') IN (?, ?))`
		args := []any{now, FilteredReason, legacyFilteredReason}
		if f.ID != 0 {
			q += ` AND id = ?`
			args = append(args, f.ID)
		}
		if f.Source != "" {
			q += ` AND source = ?`
			args = append(args, f.Source)
		}
		if f.Since != 0 {
			q += ` AND received_at >= ?`
			args = append(args, f.Since)
		}
		if f.Until != 0 {
			q += ` AND received_at < ?`
			args = append(args, f.Until)
		}
		res, err := tx.ExecContext(ctx, q, args...)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		return insertAudit(ctx, tx, a, n)
	})
	return n, err
}

// RejectPending gives up on one pending event, so it no longer blocks the
// events behind it.
func (s *Store) RejectPending(ctx context.Context, id int64, reason string, a Audit) (bool, error) {
	var n int64
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		res, err := tx.ExecContext(ctx,
			`UPDATE events SET status = 'rejected', last_error = ?, locked_until = 0 WHERE id = ? AND status = 'pending'`,
			reason, id)
		if err != nil {
			return err
		}
		n, _ = res.RowsAffected()
		if n == 0 {
			return nil
		}
		return insertAudit(ctx, tx, a, n)
	})
	return n == 1, err
}

type SourceStats struct {
	Source          string
	Pending         int64
	Delivered       int64
	Rejected        int64
	LastReceivedAt  int64
	OldestPendingAt int64
}

// Stats omits acknowledged rejections from counts but preserves last receipt time.
func (s *Store) Stats(ctx context.Context) (map[string]*SourceStats, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT source, status, COUNT(*) FILTER (WHERE acknowledged_at IS NULL), MIN(id), MAX(id) FROM events GROUP BY source, status`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	type marks struct{ newest, oldestPending int64 }
	out := map[string]*SourceStats{}
	ids := map[string]*marks{}
	for rows.Next() {
		var source, status sql.NullString
		var count, minID, maxID int64
		if err := rows.Scan(&source, &status, &count, &minID, &maxID); err != nil {
			return nil, err
		}
		st := out[source.String]
		if st == nil {
			st = &SourceStats{Source: source.String}
			out[source.String] = st
			ids[source.String] = &marks{}
		}
		m := ids[source.String]
		if maxID > m.newest {
			m.newest = maxID
		}
		switch status.String {
		case StatusDelivered:
			st.Delivered += count
		case StatusRejected:
			st.Rejected += count
		default:
			st.Pending += count
			if m.oldestPending == 0 || minID < m.oldestPending {
				m.oldestPending = minID
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()
	for name, m := range ids {
		if m.newest != 0 {
			if out[name].LastReceivedAt, err = s.receivedAt(ctx, m.newest); err != nil {
				return nil, err
			}
		}
		if m.oldestPending != 0 {
			if out[name].OldestPendingAt, err = s.receivedAt(ctx, m.oldestPending); err != nil {
				return nil, err
			}
		}
	}
	return out, nil
}

func (s *Store) receivedAt(ctx context.Context, id int64) (int64, error) {
	var at int64
	err := s.r.QueryRowContext(ctx, `SELECT COALESCE(received_at, 0) FROM events WHERE id = ?`, id).Scan(&at)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, nil
	}
	return at, err
}

type PendingInfo struct {
	Count            int64
	OldestReceivedAt int64
	OldestSource     string
}

const deliverable = `e.status = 'pending' AND EXISTS (SELECT 1 FROM sources s WHERE s.name = e.source AND s.enabled = 1 AND s.paused = 0)`

// PendingSummary covers pending events that a deliverer is actually working
// on: those of existing, enabled sources. /health and the alert use it.
func (s *Store) PendingSummary(ctx context.Context) (PendingInfo, error) {
	var p PendingInfo
	if err := s.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM events e WHERE `+deliverable).Scan(&p.Count); err != nil {
		return p, err
	}
	if p.Count == 0 {
		return p, nil
	}
	err := s.r.QueryRowContext(ctx,
		`SELECT e.source, COALESCE(e.received_at, 0) FROM events e WHERE `+deliverable+` ORDER BY e.received_at, e.id LIMIT 1`).
		Scan(&p.OldestSource, &p.OldestReceivedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return PendingInfo{}, nil
	}
	return p, err
}

// PendingCounts returns the size of each nonempty queue, grouped by source.
func (s *Store) PendingCounts(ctx context.Context) (map[string]int64, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT source, COUNT(*) FROM events WHERE status = 'pending' GROUP BY source`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int64)
	for rows.Next() {
		var name string
		var n int64
		if err := rows.Scan(&name, &n); err != nil {
			return nil, err
		}
		counts[name] = n
	}
	return counts, rows.Err()
}

// PendingDelivery contains only the fields used by the queue monitor and CLI.
type PendingDelivery struct {
	ID, EndpointID, ReceivedAt, NextAttemptAt int64
	Source, EventID, LastError                string
	Attempts                                  int
}

func (s *Store) ListPending(ctx context.Context, source string, limit int) ([]PendingDelivery, error) {
	q := `SELECT id, coalesce(source,''), coalesce(event_id,''), coalesce(endpoint_id,0),
		coalesce(received_at,0), coalesce(attempts,0), coalesce(next_attempt_at,0), coalesce(last_error,'')
		FROM events WHERE status = 'pending'`
	var args []any
	if source != "" {
		q += ` AND source = ?`
		args = append(args, source)
	}
	q += ` ORDER BY id LIMIT ?`
	rows, err := s.r.QueryContext(ctx, q, append(args, limit)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []PendingDelivery
	for rows.Next() {
		var d PendingDelivery
		if err := rows.Scan(&d.ID, &d.Source, &d.EventID, &d.EndpointID, &d.ReceivedAt, &d.Attempts, &d.NextAttemptAt, &d.LastError); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

var likeEscaper = strings.NewReplacer(`\`, `\\`, `%`, `\%`, `_`, `\_`)

type EventFilter struct {
	Source string
	Status string
	Type   string // exact event type
	From   int64  // inclusive
	To     int64  // exclusive
	Search string // matches event ID, row ID, path, query and last error
	InBody bool   // also look for Search in the body (exact bytes; slower)
	Limit  int
	Offset int
}

// ListEvents returns events newest first, without bodies.
func (s *Store) ListEvents(ctx context.Context, f EventFilter) ([]*Event, error) {
	where, args := f.conditions()
	q := `SELECT ` + eventCols + ` FROM events WHERE ` + where + ` ORDER BY id DESC LIMIT ? OFFSET ?`
	return s.queryEvents(ctx, q, append(args, f.Limit, f.Offset)...)
}

func (f EventFilter) conditions() (string, []any) {
	q := "1 = 1"
	var args []any
	if f.Source != "" {
		q += ` AND source = ?`
		args = append(args, f.Source)
	}
	if f.Status != "" {
		q += ` AND status = ?`
		args = append(args, f.Status)
	}
	if f.Type != "" {
		q += ` AND event_type = ?`
		args = append(args, f.Type)
	}
	if f.From != 0 {
		q += ` AND received_at >= ?`
		args = append(args, f.From)
	}
	if f.To != 0 {
		q += ` AND received_at < ?`
		args = append(args, f.To)
	}
	if f.Search != "" {
		like := "%" + likeEscaper.Replace(f.Search) + "%"
		rowID, err := strconv.ParseInt(f.Search, 10, 64)
		if err != nil {
			rowID = -1
		}
		q += ` AND (id = ? OR event_id LIKE ? ESCAPE '\' OR path LIKE ? ESCAPE '\' OR query LIKE ? ESCAPE '\' OR last_error LIKE ? ESCAPE '\'`
		args = append(args, rowID, like, like, like, like)
		if f.InBody {
			q += ` OR instr(CAST(body AS BLOB), CAST(? AS BLOB)) > 0`
			args = append(args, f.Search)
		}
		q += `)`
	}
	return q, args
}

func (s *Store) queryEvents(ctx context.Context, q string, args ...any) ([]*Event, error) {
	rows, err := s.r.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Event
	for rows.Next() {
		ev, err := scanEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
	}
	return out, rows.Err()
}

// PendingAhead counts the pending events of a source that will be delivered
// before the given one.
func (s *Store) PendingAhead(ctx context.Context, source string, id int64) (int64, error) {
	var n int64
	err := s.r.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM events WHERE source = ? AND status = 'pending' AND id < ?`, source, id).Scan(&n)
	return n, err
}

// RejectedSince counts rejected events per source received at or after since.
func (s *Store) RejectedSince(ctx context.Context, since int64) (map[string]int64, error) {
	rows, err := s.r.QueryContext(ctx,
		`SELECT source, COUNT(*) FROM events WHERE status = 'rejected' AND acknowledged_at IS NULL AND received_at >= ? GROUP BY source`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]int64{}
	for rows.Next() {
		var source string
		var n int64
		if err := rows.Scan(&source, &n); err != nil {
			return nil, err
		}
		out[source] = n
	}
	return out, rows.Err()
}

// EventSources lists every source name that occurs in events, including
// names that no longer exist as a source.
func (s *Store) EventSources(ctx context.Context) ([]string, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT DISTINCT source FROM events ORDER BY source`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		out = append(out, name)
	}
	return out, rows.Err()
}

const cleanupBatch = 500

// Cleanup removes delivered and rejected events older than keepDays and old
// log rows. Events go in small batches so the write lock is never held long.
func (s *Store) Cleanup(ctx context.Context, now int64, keepDays int) (int64, error) {
	cutoff := now - int64(keepDays)*86400
	var total int64
	for {
		res, err := s.w.ExecContext(ctx, `DELETE FROM events WHERE id IN (
			SELECT id FROM events WHERE status IN ('delivered', 'rejected') AND received_at < ? LIMIT ?)`,
			cutoff, cleanupBatch)
		if err != nil {
			return total, err
		}
		n, _ := res.RowsAffected()
		total += n
		if n < cleanupBatch {
			break
		}
	}
	if _, err := s.w.ExecContext(ctx, `DELETE FROM queue_samples WHERE sampled_at < ?`, cutoff); err != nil {
		return total, err
	}
	const day = 86400
	if _, err := s.w.ExecContext(ctx, `DELETE FROM mirror_log WHERE at < ?`, now-7*day); err != nil {
		return total, err
	}
	if _, err := s.w.ExecContext(ctx, `DELETE FROM debug_log WHERE at < ?`, now-7*day); err != nil {
		return total, err
	}
	if _, err := s.w.ExecContext(ctx, `DELETE FROM audit_log WHERE at < ?`, now-365*day); err != nil {
		return total, err
	}
	return total, nil
}

// StatRow is one group of the statistics query: a local day, a source and a status.
type StatRow struct {
	Day      string
	Source   string
	Status   string
	Count    int64
	Attempts int64
	DelaySum int64 // seconds between receipt and delivery, summed over delivered events
	DelayMax int64
	DurSum   int64 // milliseconds the target took to answer, summed over delivered events
	DurMax   int64
}

// EventStats groups receipts by local calendar day, including 23- and 25-hour days.
func (s *Store) EventStats(ctx context.Context, start time.Time, days int) ([]StatRow, error) {
	bounds := make([]int64, days+1)
	for i := range bounds {
		bounds[i] = start.AddDate(0, 0, i).Unix()
	}
	boundaries, _ := json.Marshal(bounds)
	rows, err := s.r.QueryContext(ctx, `WITH days AS (
		SELECT value AS start_at, lead(value) OVER (ORDER BY key) AS end_at FROM json_each(?)
	) SELECT days.start_at, source, status, COUNT(*), COALESCE(SUM(attempts), 0),
		COALESCE(SUM(CASE WHEN status = 'delivered' AND delivered_at >= received_at THEN delivered_at - received_at END), 0),
		COALESCE(MAX(CASE WHEN status = 'delivered' AND delivered_at >= received_at THEN delivered_at - received_at END), 0),
		COALESCE(SUM(CASE WHEN status = 'delivered' THEN last_duration_ms END), 0),
		COALESCE(MAX(CASE WHEN status = 'delivered' THEN last_duration_ms END), 0)
		FROM days JOIN events ON received_at >= days.start_at AND received_at < days.end_at
		WHERE acknowledged_at IS NULL GROUP BY 1, 2, 3 ORDER BY 1 DESC, 2`, string(boundaries))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []StatRow
	for rows.Next() {
		var r StatRow
		var day int64
		var source, status sql.NullString
		if err := rows.Scan(&day, &source, &status, &r.Count, &r.Attempts, &r.DelaySum, &r.DelayMax, &r.DurSum, &r.DurMax); err != nil {
			return nil, err
		}
		r.Day = time.Unix(day, 0).In(start.Location()).Format(time.DateOnly)
		r.Source, r.Status = source.String, status.String
		out = append(out, r)
	}
	return out, rows.Err()
}

// TypeCount is the number of events of one type since a moment.
type TypeCount struct {
	Type                                   string
	Received, Delivered, Rejected, Pending int64
}

// EventTypeStats counts events per event type received since `since`.
func (s *Store) EventTypeStats(ctx context.Context, since int64) ([]TypeCount, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT COALESCE(event_type, ''), COUNT(*),
		SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END), SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END)
		FROM events WHERE received_at >= ? AND acknowledged_at IS NULL GROUP BY 1 ORDER BY 2 DESC LIMIT 50`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []TypeCount
	for rows.Next() {
		var t TypeCount
		if err := rows.Scan(&t.Type, &t.Received, &t.Delivered, &t.Rejected, &t.Pending); err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// DuePending returns the ids of pending events of one queue that are due,
// oldest first. A queue that delivers several events at a time uses it.
func (s *Store) DuePending(ctx context.Context, source string, endpointID, now int64, limit int) ([]int64, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT id FROM events
		WHERE source = ? AND status = 'pending' AND COALESCE(endpoint_id, 0) = ? AND COALESCE(next_attempt_at, 0) <= ?
		ORDER BY id LIMIT ?`, source, endpointID, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// HourStat describes the events received in one hour.
type HourStat struct {
	Hour      int64 `json:"hour_unix"` // start of the hour, Unix seconds
	Received  int64 `json:"received"`
	Delivered int64 `json:"delivered"`
	Rejected  int64 `json:"rejected"`
	Pending   int64 `json:"pending"`
	DelayAvg  int64 `json:"avg_delay_seconds"`
	DelayMax  int64 `json:"max_delay_seconds"`
	DurAvg    int64 `json:"avg_response_ms"`
	DurMax    int64 `json:"max_response_ms"`
}

// HourlyStats groups the events received since `since` per hour. A growing
// delay with a steady answer time means the queue could not keep up.
func (s *Store) HourlyStats(ctx context.Context, since int64) ([]HourStat, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT (received_at / 3600) * 3600, COUNT(*),
		SUM(CASE WHEN status = 'delivered' THEN 1 ELSE 0 END), SUM(CASE WHEN status = 'rejected' THEN 1 ELSE 0 END),
		SUM(CASE WHEN status = 'pending' THEN 1 ELSE 0 END),
		COALESCE(AVG(CASE WHEN status = 'delivered' AND delivered_at >= received_at THEN delivered_at - received_at END), 0),
		COALESCE(MAX(CASE WHEN status = 'delivered' AND delivered_at >= received_at THEN delivered_at - received_at END), 0),
		COALESCE(AVG(CASE WHEN status = 'delivered' THEN last_duration_ms END), 0),
		COALESCE(MAX(CASE WHEN status = 'delivered' THEN last_duration_ms END), 0)
		FROM events WHERE received_at >= ? AND acknowledged_at IS NULL GROUP BY 1 ORDER BY 1 DESC`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HourStat
	for rows.Next() {
		var h HourStat
		var delayAvg, durAvg float64
		if err := rows.Scan(&h.Hour, &h.Received, &h.Delivered, &h.Rejected, &h.Pending, &delayAvg, &h.DelayMax, &durAvg, &h.DurMax); err != nil {
			return nil, err
		}
		h.DelayAvg, h.DurAvg = int64(delayAvg+0.5), int64(durAvg+0.5)
		out = append(out, h)
	}
	return out, rows.Err()
}
