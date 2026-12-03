package store

import (
	"context"
	"errors"
	"strings"
	"testing"
)

func TestPendingLimitsAcrossDeliveryReplayRenameAndFanout(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	for _, name := range []string{"orders", "shipping"} {
		if _, err := st.w.Exec("INSERT INTO sources(name,enabled) VALUES(?,1)", name); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.w.Exec("INSERT INTO endpoints(id,source_id) VALUES(2,1)"); err != nil {
		t.Fatal(err)
	}
	newRow := func(source, id string, ep int64) *Event {
		return &Event{Source: source, EventID: id, EndpointID: ep, Body: []byte(strings.Repeat("a", 350))}
	}
	insert := func(sourceID int64, rows ...*Event) (InsertResult, error) {
		return st.InsertEventsLimited(ctx, sourceID, rows, 1900, 2650)
	}
	first, other := newRow("orders", "one", 0), newRow("orders", "one#e2", 2)
	if r, err := insert(1, first, other); r != Inserted || err != nil {
		t.Fatal(r, err)
	}
	if r, err := insert(1, first, other); r != Duplicate || err != nil {
		t.Fatal(r, err)
	}
	if _, err := insert(1, newRow("orders", "two", 0)); !errors.Is(err, ErrSourceCapacity) {
		t.Fatal(err)
	}
	if r, err := insert(2, newRow("shipping", "a", 0)); r != Inserted || err != nil {
		t.Fatal(r, err)
	}
	if _, err := insert(2, newRow("shipping", "b", 0)); !errors.Is(err, ErrQueueCapacity) {
		t.Fatal(err)
	}
	if err := st.MarkDelivered(ctx, first.ID, 1, 1, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := st.RenameSource(ctx, 1, "renamed", 1, Audit{}); err != nil {
		t.Fatal(err)
	}
	// A provider-supplied ID may match a secondary row's displayed ID.
	collision := newRow("renamed", "one#e2", 0)
	if r, err := insert(1, collision); r != Inserted || err != nil {
		t.Fatal(r, err)
	}
	if err := st.MarkRejected(ctx, collision.ID, 1, "stopped", 1); err != nil {
		t.Fatal(err)
	}
	if n, err := st.Replay(ctx, ReplayFilter{ID: collision.ID}, 3, Audit{}); n != 1 || err != nil {
		t.Fatal(n, err)
	}
	if _, err := insert(1, newRow("renamed", "more", 0)); !errors.Is(err, ErrSourceCapacity) {
		t.Fatal(err)
	}
	if rows, err := st.ListEvents(ctx, EventFilter{Limit: 15}); err != nil || len(rows) != 4 {
		t.Fatal(len(rows), err)
	}
}
