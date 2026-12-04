package store

import (
	"context"
	"testing"
)

func TestHistoricalPerformanceScopeAndTies(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	_, err := s.w.ExecContext(ctx, `INSERT INTO events(id,source,event_id,endpoint_id,receipt_id,status,received_at,delivered_at,last_duration_ms,attempts,acknowledged_at,last_error)
		VALUES (1,'a','old',0,NULL,'delivered',299,300,10,1,NULL,''),
		(2,'a','one',0,NULL,'delivered',300,315,500,3,NULL,''),
		(3,'a','one-copy',2,2,'delivered',300,301,100,1,NULL,''),
		(4,'a','two',0,NULL,'rejected',300,NULL,0,1,310,''),
		(5,'a','three',0,NULL,'rejected',359,NULL,0,0,NULL,?),
		(6,'a','four',0,NULL,'pending',360,NULL,0,0,NULL,''),
		(7,'a','five',0,NULL,'pending',361,NULL,0,0,NULL,''),
		(8,'a','later',0,NULL,'pending',420,NULL,0,0,NULL,'')`, FilteredReason)
	if err != nil {
		t.Fatal(err)
	}
	peaks, err := s.TrafficPeaks(ctx, 300, 419)
	if err != nil {
		t.Fatal(err)
	}
	if peaks.WebhooksPerSecond != (Peak{1, 300}) || peaks.WebhooksPerMinute != (Peak{2, 300}) || peaks.RecordsPerSecond != (Peak{2, 300}) {
		t.Fatal(peaks)
	}
	dests, err := s.DestinationStats(ctx, 300, 419)
	if err != nil || len(dests) != 2 {
		t.Fatal(dests, err)
	}
	d := dests[0]
	if d.ExtraAttempts != 2 || d.Delivered != 1 || d.Pending != 2 || d.Rejected != 0 || d.AvgDelay == nil || *d.AvgDelay != 15 || d.AvgResponse == nil || *d.AvgResponse != 500 {
		t.Fatal(d)
	}
}

func TestQueuePeakCoverageAndRetention(t *testing.T) {
	s := openTemp(t)
	ctx := context.Background()
	for _, q := range []QueueSample{{At: 100, Pending: 99}, {At: 200, Pending: 4, ActiveSlots: 2, EndpointWait: 2}, {At: 200, Pending: 100}, {At: 230, Pending: 4, GlobalWait: 1, ScheduledRetry: 3, Held: 1, OldestAge: 42}} {
		if err := s.RecordQueueSample(ctx, q); err != nil {
			t.Fatal(err)
		}
	}
	history, err := s.QueuePeaks(ctx, 200, 250)
	if err != nil {
		t.Fatal(err)
	}
	if history.Samples != 2 || history.FirstAt != 200 || history.LastAt != 230 || history.Pending != (Peak{4, 200}) || history.ActiveSlots != (Peak{2, 200}) || history.EndpointWait != (Peak{2, 200}) || history.GlobalWait != (Peak{1, 230}) || history.ScheduledRetry != (Peak{3, 230}) || history.OldestAge != (Peak{42, 230}) || history.Held != (Peak{1, 230}) {
		t.Fatal(history)
	}
	if _, err := s.Cleanup(ctx, 86400+220, 1); err != nil {
		t.Fatal(err)
	}
	history, err = s.QueuePeaks(ctx, 0, 220)
	if err != nil || history.Samples != 0 || history.Pending != (Peak{}) {
		t.Fatal(history, err)
	}
}
