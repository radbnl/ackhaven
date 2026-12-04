package admin

import (
	"context"

	"relay/internal/public"
	"relay/internal/store"
)

type performanceStats struct {
	Traffic      store.TrafficPeaks       `json:"traffic_peaks"`
	Queue        store.QueuePeaks         `json:"queue_peaks"`
	Intake       *public.IntakeStats      `json:"intake_since_start,omitempty"`
	Destinations []store.DestinationStats `json:"destinations"`
}

func (s *Server) performance(ctx context.Context, start, end int64) (performanceStats, error) {
	var p performanceStats
	var err error
	if p.Traffic, err = s.o.Store.TrafficPeaks(ctx, start, end); err != nil {
		return p, err
	}
	if p.Queue, err = s.o.Store.QueuePeaks(ctx, start, end); err != nil {
		return p, err
	}
	if p.Destinations, err = s.o.Store.DestinationStats(ctx, start, end); err != nil {
		return p, err
	}
	if s.o.IntakeStats != nil {
		intake := s.o.IntakeStats()
		p.Intake = &intake
	}
	return p, nil
}

func (c *queueCapacity) sample() store.QueueSample {
	q := store.QueueSample{At: c.SampledAt, ActiveSlots: int64(c.InUse), EndpointWait: c.EndpointWait, GlobalWait: c.GlobalWait, ScheduledRetry: c.Retry, Held: c.Held}
	for _, d := range c.Destinations {
		q.Pending += d.Pending
		if d.Oldest > 0 {
			q.OldestAge = max(q.OldestAge, c.SampledAt-d.Oldest)
		}
	}
	return q
}

// RecordQueueSample is driven by the background janitor, even with no open UI.
func (s *Server) RecordQueueSample(ctx context.Context, at int64) error {
	c, err := s.queueCapacity(ctx, at, "")
	if err != nil {
		return err
	}
	return s.o.Store.RecordQueueSample(ctx, c.sample())
}
