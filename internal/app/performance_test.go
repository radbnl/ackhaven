package app_test

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"relay/internal/public"
	"relay/internal/source"
	"relay/internal/store"
)

func TestPerformancePeaksOnPageAndAPI(t *testing.T) {
	const token = "read-only-stats-test"
	h := start(t, withAdmin(), withEnv("STATS_API_TOKEN", token))
	receiver := newPortal(t)
	src := h.addSource(source.Input{Name: "private-queue-name", Target: receiver.URL()})
	ctx := context.Background()
	if err := h.app.Sources().SetPaused(ctx, src.ID, true, source.Actor{}); err != nil {
		t.Fatal(err)
	}
	if fields, err := h.app.Sources().AddEndpoint(ctx, src.ID, "private-receiver", receiver.URL()+"/copy", "", source.Actor{}); err != nil || len(fields) > 0 {
		t.Fatal(fields, err)
	}

	start := h.clock.Now().Unix()
	eventually(t, "initial sample", func() bool {
		history, err := h.app.Store().QueuePeaks(ctx, start, start)
		return err == nil && history.Samples == 1
	})
	for range 3 {
		h.post("/in/"+src.Name, nil, nil)
	}
	h.clock.Advance(10 * time.Second)
	h.post("/in/"+src.Name, nil, nil)
	h.clock.Advance(30 * time.Second)
	now := h.clock.Now().Unix()
	eventually(t, "background queue sample without dashboard visitors", func() bool {
		log, err := h.app.Store().QueuePeaks(ctx, start, now)
		return err == nil && log.Pending.Value == 8 && log.Held.Value == 8
	})
	read := func(expectIntake int) {
		t.Helper()
		a := h.admin()
		req, _ := http.NewRequest("GET", a.url("/api/stats?days=1"), nil)
		req.Header.Set("Authorization", "Bearer "+token)
		resp, body := a.do(req)
		if resp.StatusCode != 200 {
			t.Fatal(resp.StatusCode, body)
		}
		for _, private := range []string{src.Name, "private-receiver", receiver.URL()} {
			if strings.Contains(body, private) {
				t.Fatal("performance API disclosed a source or destination")
			}
		}
		var payload struct {
			Performance struct {
				Traffic      store.TrafficPeaks       `json:"traffic_peaks"`
				Queue        store.QueuePeaks         `json:"queue_peaks"`
				Intake       public.IntakeStats       `json:"intake_since_start"`
				Destinations []store.DestinationStats `json:"destinations"`
			}
		}
		if err := json.Unmarshal([]byte(body), &payload); err != nil {
			t.Fatal(err)
		}
		p := payload.Performance
		if p.Traffic.WebhooksPerSecond != (store.Peak{Value: 3, At: start}) || p.Traffic.WebhooksPerMinute != (store.Peak{Value: 4, At: start - start%60}) || p.Traffic.RecordsPerSecond.Value != 6 {
			t.Fatalf("traffic peaks: %+v", p.Traffic)
		}
		if p.Queue.Pending != (store.Peak{Value: 8, At: now}) || p.Queue.OldestAge.Value != 40 || p.Queue.Held.Value != 8 || p.Queue.SampleIntervalSeconds != 30 || p.Intake.Peak != expectIntake {
			t.Fatalf("queue or intake peak missing: %+v %+v", p.Queue, p.Intake)
		}
		if len(p.Destinations) != 2 {
			t.Fatal(p.Destinations)
		}
		for _, d := range p.Destinations {
			if d.SourceID != src.ID || d.Pending != 4 || d.AvgResponse != nil {
				t.Fatal(d)
			}
		}
		_, page := h.loggedIn().get("/stats?days=1")
		requirePageText(t, page, "Webhooks in one second</span><strong>3", "Webhooks in one clock minute</span><strong>4", "Delivery records in one second</span><strong>6", "Pending deliveries</td><td>8", "private-receiver")
	}
	read(1)
	h.restart()
	read(0)
}
