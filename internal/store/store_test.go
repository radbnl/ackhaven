package store

import (
	"bytes"
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"
)

func openTemp(t *testing.T) *Store {
	t.Helper()
	st, err := Open(context.Background(), filepath.Join(t.TempDir(), "relay.sqlite"), nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { st.Close() })
	return st
}

// The legacy plaintext queue retains WAL and synchronous FULL on both pools.
func TestPragmasOnEveryConnection(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	for name, db := range map[string]*sql.DB{"schrijver": st.w, "lezers": st.r} {
		var conns []*sql.Conn
		for i := 0; i < 4 && (name == "lezers" || i < 1); i++ {
			c, err := db.Conn(ctx)
			if err != nil {
				t.Fatal(err)
			}
			conns = append(conns, c)
		}
		for i, c := range conns {
			var mode string
			var sync, busy int
			if err := c.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil {
				t.Fatal(err)
			}
			if err := c.QueryRowContext(ctx, "PRAGMA synchronous").Scan(&sync); err != nil {
				t.Fatal(err)
			}
			if err := c.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busy); err != nil {
				t.Fatal(err)
			}
			if mode != "wal" || sync != 2 || busy != 5000 {
				t.Errorf("%s connection %d: journal_mode=%s synchronous=%d busy_timeout=%d", name, i, mode, sync, busy)
			}
			c.Close()
		}
	}
	if _, err := st.r.ExecContext(ctx, `DELETE FROM events`); err == nil {
		t.Error("reader pool permits writes despite query_only")
	}
}

func TestInsertEventOutcomes(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	src := &Source{Name: "shop", Target: "http://x.test", Mode: ModeQueue, Methods: []string{"POST"}, Enabled: true}
	if err := st.CreateSource(ctx, src, Audit{}); err != nil {
		t.Fatal(err)
	}
	ev := &Event{Source: "shop", EventID: "a", ReceivedAt: 100, Method: "POST", Headers: map[string]string{"x": "y"}, Body: []byte{0, 1, 2, 0xff}}
	if res, err := st.InsertEvent(ctx, src.ID, ev); err != nil || res != Inserted || ev.ID == 0 {
		t.Fatalf("nieuw: %v %v", res, err)
	}
	dup := &Event{Source: "shop", EventID: "a", ReceivedAt: 200, Method: "POST", Body: []byte("anders")}
	if res, err := st.InsertEvent(ctx, src.ID, dup); err != nil || res != Duplicate || dup.ID != ev.ID {
		t.Fatalf("duplicate: %v %v (id %d)", res, err, dup.ID)
	}
	got, err := st.Event(ctx, ev.ID, -1)
	if err != nil || !bytes.Equal(got.Body, ev.Body) || got.Headers["x"] != "y" || got.NextAttemptAt != 100 {
		t.Fatalf("teruggelezen: %+v %v", got, err)
	}
	if part, _ := st.Event(ctx, ev.ID, 2); !bytes.Equal(part.Body, []byte{0, 1}) || part.BodySize != 4 {
		t.Fatalf("voorvertoning: %v, grootte %d", part.Body, part.BodySize)
	}

	// A source that is disabled, renamed or gone must not receive events.
	if err := st.SetSourceEnabled(ctx, src.ID, false, 300, Audit{}); err != nil {
		t.Fatal(err)
	}
	if res, _ := st.InsertEvent(ctx, src.ID, &Event{Source: "shop", EventID: "b", Method: "POST"}); res != SourceGone {
		t.Fatalf("disabled source: %v", res)
	}
	st.SetSourceEnabled(ctx, src.ID, true, 300, Audit{})
	if _, err := st.RenameSource(ctx, src.ID, "shop-nieuw", 300, Audit{}); err != nil {
		t.Fatal(err)
	}
	if res, _ := st.InsertEvent(ctx, src.ID, &Event{Source: "shop", EventID: "c", Method: "POST"}); res != SourceGone {
		t.Fatalf("old name after rename: %v", res)
	}
	if res, _ := st.InsertEvent(ctx, src.ID, &Event{Source: "shop-nieuw", EventID: "c", Method: "POST"}); res != Inserted {
		t.Fatalf("new name after rename: %v", res)
	}
	if id, _, ok, _ := st.HeadPending(ctx, "shop-nieuw", 0); !ok || id != ev.ID {
		t.Fatalf("existing event did not move with source (head: %d, %v)", id, ok)
	}
	if err := st.DeleteSource(ctx, src.ID, Audit{}); err != ErrHasPending {
		t.Fatalf("deleting a source with pending events: %v", err)
	}
}

// An existing database from the older version: the events table lacks
// locked_until, holds NULLs, a body stored as TEXT and headers as lists.
func TestOpenUpgradesOlderEventsTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "relay.sqlite")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	for _, stmt := range []string{
		`CREATE TABLE events (id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, event_id TEXT, received_at INTEGER,
			method TEXT DEFAULT 'POST', path TEXT DEFAULT '', query TEXT DEFAULT '', headers TEXT, body BLOB,
			status TEXT DEFAULT 'pending', attempts INTEGER DEFAULT 0, next_attempt_at INTEGER,
			delivered_at INTEGER, last_error TEXT)`,
		`CREATE UNIQUE INDEX idx_events_unique ON events (source, event_id)`,
		`INSERT INTO events (source, event_id, received_at, method, path, query, headers, body, next_attempt_at)
			VALUES ('oud', 'e1', 50, NULL, 'hook/x', '?a=1', '{"Content-Type":["application/json"],"x-a":"b"}', 'hallo', NULL)`,
		`INSERT INTO events (source, event_id, received_at, status, headers, body) VALUES ('oud', 'e2', 60, 'delivered', NULL, NULL)`,
	} {
		if _, err := old.Exec(stmt); err != nil {
			t.Fatal(err)
		}
	}
	old.Close()

	ctx := context.Background()
	st, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatalf("open existing database: %v", err)
	}
	defer st.Close()
	var n int
	if err := st.r.QueryRowContext(ctx, `SELECT COUNT(*) FROM pragma_table_info('events') WHERE name = 'locked_until'`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("locked_until column missing (%d, %v)", n, err)
	}
	ev, err := st.Event(ctx, 1, -1)
	if err != nil {
		t.Fatal(err)
	}
	if ev.Method != "POST" || ev.Path != "/hook/x" || ev.Query != "a=1" || string(ev.Body) != "hallo" || ev.BodySize != 5 {
		t.Errorf("legacy row decoded as %+v", ev)
	}
	if ev.ReceivedAtMs != 0 || ev.FirstSentAtMs != 0 {
		t.Fatal("legacy event has an invented millisecond measurement")
	}
	if ev.Headers["content-type"] != "application/json" || ev.Headers["x-a"] != "b" {
		t.Errorf("legacy row headers: %v", ev.Headers)
	}
	if id, due, ok, err := st.HeadPending(ctx, "oud", 0); err != nil || !ok || id != 1 || due != 0 {
		t.Errorf("legacy pending row: id %d, due %d, ok %v, %v", id, due, ok, err)
	}
	if e2, err := st.Event(ctx, 2, -1); err != nil || e2.Status != StatusDelivered || len(e2.Headers) != 0 || len(e2.Body) != 0 {
		t.Errorf("row with NULL values: %+v %v", e2, err)
	}
	stats, err := st.Stats(ctx)
	if err != nil || stats["oud"].Pending != 1 || stats["oud"].Delivered != 1 || stats["oud"].OldestPendingAt != 50 || stats["oud"].LastReceivedAt != 60 {
		t.Errorf("tellingen: %+v %v", stats["oud"], err)
	}
	// Opening twice must not change anything.
	st.Close()
	if st, err = Open(ctx, path, nil); err != nil {
		t.Fatalf("open database a second time: %v", err)
	}
}

func TestImportHappensOnlyOnce(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	seed := func() []*Source {
		return []*Source{{Name: "a", Target: "http://x.test", Mode: ModeQueue, Enabled: true}}
	}
	if ok, err := st.ImportSources(ctx, seed(), 1, Audit{Action: "import", Details: "{n} bronnen"}); err != nil || !ok {
		t.Fatalf("initial import: %v %v", ok, err)
	}
	list, _ := st.ListSources(ctx)
	if len(list) != 1 {
		t.Fatalf("%d sources after import", len(list))
	}
	if err := st.DeleteSource(ctx, list[0].ID, Audit{}); err != nil {
		t.Fatal(err)
	}
	if ok, err := st.ImportSources(ctx, seed(), 2, Audit{}); err != nil || ok {
		t.Fatalf("configuration imported again after deleting all sources (%v, %v)", ok, err)
	}
	audit, _ := st.ListAudit(ctx, 10)
	if len(audit) != 1 || audit[0].Details != "1 bronnen" {
		t.Fatalf("import audit entry: %+v", audit)
	}
}

func TestCleanupKeepsPendingAndRecent(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	src := &Source{Name: "s", Target: "http://x.test", Mode: ModeQueue, Enabled: true}
	if err := st.CreateSource(ctx, src, Audit{}); err != nil {
		t.Fatal(err)
	}
	const day = 86400
	now := int64(100 * day)
	add := func(id string, receivedAt int64, status string) int64 {
		ev := &Event{Source: "s", EventID: id, ReceivedAt: receivedAt, Method: "POST"}
		if _, err := st.InsertEvent(ctx, src.ID, ev); err != nil {
			t.Fatal(err)
		}
		switch status {
		case StatusDelivered:
			st.MarkDelivered(ctx, ev.ID, 1, receivedAt, 5)
		case StatusRejected:
			st.MarkRejected(ctx, ev.ID, 1, "nee", 5)
		}
		return ev.ID
	}
	oldDelivered := add("old-d", now-31*day, StatusDelivered)
	oldRejected := add("old-r", now-31*day, StatusRejected)
	oldPending := add("old-p", now-90*day, StatusPending)
	recent := add("new-d", now-29*day, StatusDelivered)
	st.AddMirrorLog(ctx, MirrorEntry{EventID: "x", Source: "s", At: now - 8*day})
	st.AddMirrorLog(ctx, MirrorEntry{EventID: "y", Source: "s", At: now - 6*day})
	st.AddAudit(ctx, Audit{At: now - 366*day, Action: "oud"})
	st.AddAudit(ctx, Audit{At: now - 364*day, Action: "nieuw"})

	removed, err := st.Cleanup(ctx, now, 30)
	if err != nil || removed != 2 {
		t.Fatalf("opgeruimd: %d, %v", removed, err)
	}
	for id, want := range map[int64]bool{oldDelivered: false, oldRejected: false, oldPending: true, recent: true} {
		_, err := st.Event(ctx, id, 0)
		if (err == nil) != want {
			t.Errorf("event %d: present=%v, expected %v", id, err == nil, want)
		}
	}
	if logs, _ := st.ListMirrorLog(ctx, 10); len(logs) != 1 || logs[0].EventID != "y" {
		t.Errorf("mirror log after cleanup: %+v", logs)
	}
	if audit, _ := st.ListAudit(ctx, 10); len(audit) != 1 || audit[0].Action != "nieuw" {
		t.Errorf("audit log after cleanup: %+v", audit)
	}
}

func TestEventStatsLocalMidnightAcrossClockChange(t *testing.T) {
	st := openTemp(t)
	loc, err := time.LoadLocation("Europe/Amsterdam")
	if err != nil {
		t.Fatal(err)
	}
	start := time.Date(2026, 10, 24, 0, 0, 0, 0, loc)
	ctx := context.Background()
	for _, d := range []int{0, 1, 1, 2} {
		stamp := start.AddDate(0, 0, d).Add(15 * time.Minute)
		if _, err := st.w.ExecContext(ctx, `INSERT INTO events(source, event_id, received_at) VALUES ('shop',lower(hex(randomblob(8))),?)`, stamp.Unix()); err != nil {
			t.Fatal(err)
		}
	}
	rows, err := st.EventStats(ctx, start, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 3 || rows[2].Day != "2026-10-24" || rows[2].Count != 1 || rows[1].Day != "2026-10-25" || rows[1].Count != 2 || rows[0].Day != "2026-10-26" || rows[0].Count != 1 {
		t.Fatalf("unbalanced daily groups: %+v", rows)
	}
}
