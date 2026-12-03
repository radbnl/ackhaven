package store

import (
	"context"
	"testing"
)

func TestFilteredDeliveriesStayOutOfBothReplayPaths(t *testing.T) {
	st := openTemp(t)
	ctx := context.Background()
	if _, err := st.w.ExecContext(ctx, "INSERT INTO sources(name,enabled) VALUES('shop',1)"); err != nil {
		t.Fatal(err)
	}
	for i, reason := range []string{FilteredReason, legacyFilteredReason, "HTTP 422"} {
		ev := &Event{Source: "shop", EventID: []string{"new", "legacy", "ordinary"}[i], Status: StatusRejected, LastError: reason, Method: "POST"}
		if result, err := st.InsertEvent(ctx, 1, ev); err != nil || result != Inserted {
			t.Fatal(result, err)
		}
		if ev.Filtered() {
			if n, err := st.Replay(ctx, ReplayFilter{ID: ev.ID}, 1, Audit{}); err != nil || n != 0 {
				t.Fatal(n, err)
			}
		}
	}
	if n, err := st.Replay(ctx, ReplayFilter{Source: "shop"}, 1, Audit{}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
}
