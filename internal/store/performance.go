package store

import (
	"context"
	"time"
)

type Peak struct {
	Value int64 `json:"value"`
	At    int64 `json:"at_unix,omitempty"`
}

// Rows are read oldest first, so ties keep the first occurrence.
func (p *Peak) observe(value, at int64) {
	if value > p.Value {
		p.Value, p.At = value, at
	}
}

type TrafficPeaks struct {
	WebhooksPerSecond Peak `json:"webhooks_per_second"`
	WebhooksPerMinute Peak `json:"webhooks_per_clock_minute"`
	RecordsPerSecond  Peak `json:"delivery_records_per_second"`
}

// TrafficPeaks counts a fan-out once on the receipt side and once per retained
// row on the delivery side. Keep the Go working set independent of traffic.
func (s *Store) TrafficPeaks(ctx context.Context, start, end int64) (TrafficPeaks, error) {
	var out TrafficPeaks
	rows, err := s.r.QueryContext(ctx, `SELECT received_at, count(distinct `+receiptKey+`), count(*) FROM events
		WHERE received_at BETWEEN ? AND ? AND acknowledged_at IS NULL GROUP BY received_at ORDER BY received_at`, start, end)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	var minute, minuteCount int64
	for rows.Next() {
		var at, webhooks, records int64
		if err := rows.Scan(&at, &webhooks, &records); err != nil {
			return out, err
		}
		bucket := at - at%60
		if minute != bucket {
			minute, minuteCount = bucket, 0
		}
		minuteCount += webhooks
		out.WebhooksPerMinute.observe(minuteCount, minute)
		out.WebhooksPerSecond.observe(webhooks, at)
		out.RecordsPerSecond.observe(records, at)
	}
	return out, rows.Err()
}

const QueueSampleInterval = 30 * time.Second

type QueueSample struct {
	At, Pending, ActiveSlots, EndpointWait, GlobalWait, ScheduledRetry, Held, OldestAge int64
}

func (s *Store) RecordQueueSample(ctx context.Context, q QueueSample) error {
	_, err := s.w.ExecContext(ctx, `INSERT INTO queue_samples(sampled_at,pending,active_slots,endpoint_wait,global_wait,scheduled_retry,held,oldest_age)
		VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(sampled_at) DO NOTHING`, q.At, q.Pending, q.ActiveSlots, q.EndpointWait, q.GlobalWait, q.ScheduledRetry, q.Held, q.OldestAge)
	return err
}

type QueuePeaks struct {
	SampleIntervalSeconds int64 `json:"sample_interval_seconds"`
	Samples               int64 `json:"sample_count"`
	FirstAt               int64 `json:"first_sample_unix,omitempty"`
	LastAt                int64 `json:"last_sample_unix,omitempty"`
	Pending               Peak  `json:"pending"`
	ActiveSlots           Peak  `json:"active_slots"`
	EndpointWait          Peak  `json:"waiting_for_endpoint_slot"`
	GlobalWait            Peak  `json:"waiting_for_global_slot"`
	ScheduledRetry        Peak  `json:"retry_scheduled"`
	Held                  Peak  `json:"held"`
	OldestAge             Peak  `json:"oldest_age_seconds"`
}

func (s *Store) QueuePeaks(ctx context.Context, start, end int64) (QueuePeaks, error) {
	out := QueuePeaks{SampleIntervalSeconds: int64(QueueSampleInterval / time.Second)}
	rows, err := s.r.QueryContext(ctx, `SELECT sampled_at,pending,active_slots,endpoint_wait,global_wait,scheduled_retry,held,oldest_age
		FROM queue_samples WHERE sampled_at BETWEEN ? AND ? ORDER BY sampled_at`, start, end)
	if err != nil {
		return out, err
	}
	defer rows.Close()
	for rows.Next() {
		var q QueueSample
		if err := rows.Scan(&q.At, &q.Pending, &q.ActiveSlots, &q.EndpointWait, &q.GlobalWait, &q.ScheduledRetry, &q.Held, &q.OldestAge); err != nil {
			return out, err
		}
		if out.Samples == 0 {
			out.FirstAt = q.At
		}
		out.Samples++
		out.LastAt = q.At
		out.Pending.observe(q.Pending, q.At)
		out.ActiveSlots.observe(q.ActiveSlots, q.At)
		out.EndpointWait.observe(q.EndpointWait, q.At)
		out.GlobalWait.observe(q.GlobalWait, q.At)
		out.ScheduledRetry.observe(q.ScheduledRetry, q.At)
		out.Held.observe(q.Held, q.At)
		out.OldestAge.observe(q.OldestAge, q.At)
	}
	return out, rows.Err()
}

type DestinationStats struct {
	SourceID      int64    `json:"source_id"`
	EndpointID    int64    `json:"endpoint_id"`
	Source        string   `json:"-"`
	Delivered     int64    `json:"delivered"`
	Pending       int64    `json:"pending"`
	Rejected      int64    `json:"rejected"`
	ExtraAttempts int64    `json:"retry_attempts"`
	AvgDelay      *float64 `json:"avg_delivery_delay_seconds"`
	AvgResponse   *float64 `json:"avg_response_ms"`
}

// DestinationStats ranks queues with the most retry attempts first, then the
// longest average receipt-to-delivery delay. API consumers see only numeric IDs.
func (s *Store) DestinationStats(ctx context.Context, start, end int64) ([]DestinationStats, error) {
	rows, err := s.r.QueryContext(ctx, `SELECT coalesce(s.id,0),coalesce(e.endpoint_id,0),coalesce(e.source,''),
		count(*) FILTER (WHERE e.status='delivered'), count(*) FILTER (WHERE e.status='pending'),count(*) FILTER (WHERE e.status='rejected'),
		sum(max(coalesce(e.attempts,0)-1,0)) AS retries,
		avg(CASE WHEN e.status='delivered' AND e.delivered_at>=e.received_at THEN e.delivered_at-e.received_at END) AS delay,
		avg(CASE WHEN e.status='delivered' THEN e.last_duration_ms END) AS response
		FROM events e LEFT JOIN sources s ON s.name=e.source
		WHERE e.received_at BETWEEN ? AND ? AND e.acknowledged_at IS NULL
		AND NOT (e.status='rejected' AND coalesce(e.last_error,'') IN (?,?))
		GROUP BY e.source,e.endpoint_id ORDER BY retries DESC, delay DESC, response DESC, count(*) DESC, e.source,e.endpoint_id LIMIT 10`, start, end, FilteredReason, legacyFilteredReason)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []DestinationStats{}
	for rows.Next() {
		var d DestinationStats
		if err := rows.Scan(&d.SourceID, &d.EndpointID, &d.Source, &d.Delivered, &d.Pending, &d.Rejected, &d.ExtraAttempts, &d.AvgDelay, &d.AvgResponse); err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
