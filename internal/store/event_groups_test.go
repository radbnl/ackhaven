package store

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
)

func TestExistingWebhookGroupsAndPagination(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "relay.sqlite")
	old, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	_, err = old.Exec(`CREATE TABLE events (
		id INTEGER PRIMARY KEY AUTOINCREMENT, source TEXT, received_at INTEGER, event_id TEXT, endpoint_id INTEGER, status TEXT);
		INSERT INTO events(source, received_at, event_id, endpoint_id, status) VALUES
		('shop', 10, 'order', 0, 'delivered'),
		('shop', 10, 'order#e2', 2, 'pending'),
		('shop', 10, 'order#e2', 0, 'delivered'),
		('shop', 10, 'order#e2#e2', 2, 'delivered'),
		('other', 10, 'order', 0, 'pending'),
		('shop', 20, 'order#e3', 3, 'pending'),
		('shop', 20, 'order#e4', 4, 'rejected')`)
	old.Close()
	if err != nil {
		t.Fatal(err)
	}
	st, err := Open(ctx, path, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	page := func(f EventFilter, id int64, sender string, count int) EventGroup {
		t.Helper()
		f.Limit = 1
		result, err := st.ListEventGroups(ctx, f)
		groups := result.Groups
		if err != nil || len(groups) != 1 {
			t.Fatalf("list groups: %v, %v", groups, err)
		}
		g := groups[0]
		if g.ID != id || g.SenderID != sender || len(g.Deliveries) != count {
			t.Fatalf("group %d (%s), %d deliveries", g.ID, g.SenderID, len(g.Deliveries))
		}
		return g
	}
	page(EventFilter{}, 6, "order", 2)
	page(EventFilter{Offset: 1}, 5, "order", 1)
	page(EventFilter{Offset: 2}, 3, "order#e2", 2)
	g := page(EventFilter{Offset: 3}, 1, "order", 2)
	if g.Delivered != 1 || g.Pending != 1 {
		t.Fatalf("legacy delivery counts: %+v", g)
	}
	if _, err := st.w.Exec("DELETE FROM events WHERE id=6"); err != nil {
		t.Fatal(err)
	}
	g = page(EventFilter{Status: StatusRejected}, 6, "order", 1)
	if g.Rejected != 1 {
		t.Fatalf("expected a retained rejected delivery: %+v", g)
	}
	if _, err := st.w.Exec("UPDATE events SET body = ?, headers = ? WHERE id = 7", []byte("receipt"), `{"x-order":"42"}`); err != nil {
		t.Fatal(err)
	}
	detail, err := st.EventGroup(ctx, 6, 3)
	if err != nil || detail.SenderID != "order" || len(detail.Deliveries) != 1 || detail.First.ID != 7 {
		t.Fatalf("webhook detail after retention: %+v, %v", detail, err)
	}
	if ev := detail.First; string(ev.Body) != "rec" || ev.BodySize != 7 || ev.Headers["x-order"] != "42" {
		t.Fatalf("unexpected retained request preview: %+v", ev)
	}
	delivery, err := st.Event(ctx, 7, 0)
	if err != nil || delivery.ReceiptID != detail.ID {
		t.Fatalf("retained delivery's webhook: %+v, %v", delivery, err)
	}
	if _, err := st.EventGroup(ctx, 7, 0); !errors.Is(err, ErrNotFound) {
		t.Fatalf("a sibling delivery ID should not identify a separate webhook: %v", err)
	}
}

func TestEventListTotalsFollowFiltersAcrossPages(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	_, err := st.w.ExecContext(ctx, `INSERT INTO events(id,source,event_id,receipt_id,status,received_at,event_type,body,acknowledged_at) VALUES
		(1,'shop','first',NULL,'delivered',10,'order','secret fixture',NULL),
		(2,'shop','first-copy',1,'rejected',10,'order','secret fixture',NULL),
		(3,'shop','second',NULL,'rejected',12,'order','secret fixture',14),
		(4,'shop','third',NULL,'pending',13,'quote','else',NULL),
		(5,'shop','fourth',NULL,'rejected',18,'order','secret fixture',NULL),
		(6,'other','fifth',NULL,'rejected',12,'order','secret fixture',NULL)`)
	if err != nil {
		t.Fatal(err)
	}
	f := EventFilter{Limit: 1}
	all, err := st.ListEventGroups(ctx, f)
	if err != nil || all.Totals != (EventListTotals{Webhooks: 5, Records: 6, Delivered: 1, Pending: 1, OpenRejections: 3, Acknowledged: 1}) {
		t.Fatal(all.Totals, err)
	}
	f = EventFilter{Source: "shop", Status: StatusRejected, Type: "order", From: 10, To: 18, Search: "secret fixture", InBody: true, Limit: 1, Offset: 1}
	match, err := st.ListEventGroups(ctx, f)
	if err != nil || match.Totals != (EventListTotals{Webhooks: 2, Records: 2, OpenRejections: 1, Acknowledged: 1}) || len(match.Groups) != 1 || len(match.Groups[0].Deliveries) != 2 {
		t.Fatal(match, err)
	}
	f.Search = "no matching body"
	empty, err := st.ListEventGroups(ctx, f)
	if err != nil || empty.Totals != (EventListTotals{}) {
		t.Fatal(empty, err)
	}
}
