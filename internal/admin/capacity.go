package admin

import (
	"context"

	"relay/internal/deliver"
	"relay/internal/store"
)

const (
	readyToSend    = "Ready to send"
	endpointFull   = "Waiting for endpoint slot"
	globalFull     = "Waiting for global slot"
	retryScheduled = "Retry scheduled"
	working        = "Processing"
)

type destinationLoad struct {
	store.QueueLoad
	Assigned, Limit int
	ReadyReason     string
}

type queueCapacity struct {
	InUse, Limit                                 int
	EndpointWait, GlobalWait, Retry, Held, Ready int64
	Destinations                                 []destinationLoad
	Counts                                       map[string]int64
	reasons                                      map[string]map[int64]string
	assignments                                  map[int64]string
	SampledAt                                    int64
}

func (s *Server) queueCapacity(ctx context.Context, now int64, sourceFilter string) (*queueCapacity, error) {
	var workers deliver.Capacity
	if s.o.Deliver != nil {
		workers = s.o.Deliver.Capacity()
	}
	loads, err := s.o.Store.QueueLoads(ctx, now, workers.ActiveIDs, workers.WaitingIDs)
	if err != nil {
		return nil, err
	}
	c := &queueCapacity{InUse: len(workers.ActiveIDs), Limit: workers.Limit, SampledAt: now,
		Counts: make(map[string]int64), reasons: make(map[string]map[int64]string), assignments: make(map[int64]string)}
	for _, id := range workers.ActiveIDs {
		c.assignments[id] = working
	}
	for _, id := range workers.WaitingIDs {
		c.assignments[id] = globalFull
	}
	for _, q := range loads {
		c.Counts[q.Source] += q.Pending
		if sourceFilter != "" && q.Source != sourceFilter {
			continue
		}
		d := destinationLoad{QueueLoad: q, ReadyReason: "Source unavailable"}
		if src, ok := s.o.Sources.ByName(q.Source); ok {
			worker := workers.Destination(src.ID, q.EndpointID)
			d.Limit, d.Assigned = src.Concurrency, worker.Assigned
			ep, known := src.Endpoint(q.EndpointID)
			switch {
			case !src.Enabled:
				d.ReadyReason = "Source disabled"
			case src.Paused:
				d.ReadyReason = "Source paused"
			case q.EndpointID != 0 && (!known || !ep.Enabled):
				d.ReadyReason = "Destination unavailable"
			case d.Limit == 1 && q.HeadDue > now:
				d.ReadyReason = "Behind oldest retry"
			case d.Limit > 1 && worker.HoldUntil > now:
				d.ReadyReason = "Destination backoff"
			case d.Assigned >= d.Limit:
				d.ReadyReason = endpointFull
			default:
				d.ReadyReason = readyToSend
			}
		}
		switch d.ReadyReason {
		case endpointFull:
			c.EndpointWait += q.Ready
		case readyToSend:
			c.Ready += q.Ready
		default:
			c.Held += q.Ready
		}
		c.GlobalWait += q.GlobalWait
		c.Retry += q.Retry
		if c.reasons[q.Source] == nil {
			c.reasons[q.Source] = make(map[int64]string)
		}
		c.reasons[q.Source][q.EndpointID] = d.ReadyReason
		c.Destinations = append(c.Destinations, d)
	}
	return c, nil
}

func (c *queueCapacity) Reason(ev store.PendingDelivery) string {
	if state := c.assignments[ev.ID]; state != "" {
		return state
	}
	if ev.NextAttemptAt > c.SampledAt {
		return retryScheduled
	}
	if state := c.reasons[ev.Source][ev.EndpointID]; state != "" {
		return state
	}
	return "Queue changed"
}
