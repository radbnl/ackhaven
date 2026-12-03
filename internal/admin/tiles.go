package admin

import (
	"context"
	"time"

	"relay/internal/store"
)

type tiles struct {
	Pending        int64
	OldestAge      int64
	HasPending     bool
	ReceivedToday  int64
	DeliveredToday int64
	RejectedToday  int64
	Sources        int
	Disabled       int
}

// tiles are the few numbers shown large at the top of the overview.
func (s *Server) tiles(ctx context.Context, now time.Time, rows []overviewRow) tiles {
	var t tiles
	for _, row := range rows {
		t.Pending += row.Pending
		if row.HasPending && row.OldestAge >= t.OldestAge {
			t.HasPending, t.OldestAge = true, row.OldestAge
		}
		if row.Known {
			t.Sources++
			if !row.Enabled {
				t.Disabled++
			}
		}
	}
	midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, now.Location())
	_, offset := now.Zone()
	if stats, err := s.o.Store.EventStats(ctx, midnight.Unix(), offset); err == nil {
		for _, st := range stats {
			t.ReceivedToday += st.Count
			switch st.Status {
			case store.StatusDelivered:
				t.DeliveredToday += st.Count
			case store.StatusRejected:
				t.RejectedToday += st.Count
			}
		}
	}
	return t
}
