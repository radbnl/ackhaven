package store

import (
	"context"
	"database/sql"
	"strconv"
	"strings"
)

// Each intake transaction uses its first delivery's row ID as the receipt ID.
// The first row stores NULL and subsequent rows keep that ID even if retention
// later removes the first delivery.
func groupLegacyDeliveries(ctx context.Context, tx *sql.Tx) error {
	// Older rows carry the sender ID with an endpoint-specific suffix. Remove
	// only the exact suffix Ackhaven added, including when the sender ID itself
	// contains "#e". A filtered receipt did not produce any deliveries.
	_, err := tx.ExecContext(ctx, `WITH originals AS (
		SELECT id, source, received_at,
			CASE WHEN endpoint_id > 0 AND substr(event_id, -length('#e' || endpoint_id)) = ('#e' || endpoint_id)
			     THEN substr(event_id, 1, length(event_id) - length('#e' || endpoint_id))
			     ELSE event_id END AS sender_id
		FROM events
		WHERE event_id <> '' AND source IS NOT NULL AND received_at IS NOT NULL
		  AND NOT (coalesce(status, '') = 'rejected' AND coalesce(last_error, '') IN (?, ?))
	), grouped AS MATERIALIZED (
		SELECT id, min(id) OVER (PARTITION BY source, received_at, sender_id) AS first_id FROM originals
	)
	UPDATE events SET receipt_id = grouped.first_id FROM grouped
	WHERE events.id = grouped.id AND grouped.id <> grouped.first_id AND events.endpoint_id > 0`,
		FilteredReason, legacyFilteredReason)
	return err
}

// EventGroup represents one incoming webhook and its retained destination rows.
type EventGroup struct {
	ID         int64
	SenderID   string
	First      *Event
	Deliveries []*Event
	Delivered  int
	Rejected   int
	Pending    int
}

const receiptKey = "COALESCE(receipt_id, id)"

type EventListTotals struct {
	Webhooks, Records, Delivered, Pending, OpenRejections, Acknowledged int64
}

type EventGroupPage struct {
	Groups []EventGroup
	Totals EventListTotals
}

// Totals count matching rows before pagination. Expanded webhook groups also
// include their siblings. Both reads share a snapshot as deliveries change.
func (s *Store) ListEventGroups(ctx context.Context, f EventFilter) (EventGroupPage, error) {
	var page EventGroupPage
	tx, err := s.r.BeginTx(ctx, nil)
	if err != nil {
		return page, err
	}
	defer tx.Rollback()
	where, args := f.conditions()
	t := &page.Totals
	err = tx.QueryRowContext(ctx, `SELECT count(distinct `+receiptKey+`), count(*),
		count(*) FILTER (WHERE status='delivered'), count(*) FILTER (WHERE coalesce(status,'pending')='pending'),
		count(*) FILTER (WHERE status='rejected' AND acknowledged_at IS NULL),
		count(*) FILTER (WHERE status='rejected' AND acknowledged_at IS NOT NULL)
		FROM events WHERE `+where, args...).Scan(&t.Webhooks, &t.Records, &t.Delivered, &t.Pending, &t.OpenRejections, &t.Acknowledged)
	if err != nil {
		return page, err
	}
	selection := receiptKey + ` IN (
		SELECT DISTINCT ` + receiptKey + ` FROM events WHERE ` + where + `
		ORDER BY ` + receiptKey + ` DESC LIMIT ? OFFSET ?
	)`
	page.Groups, err = queryEventGroups(ctx, tx, selection, append(args, f.Limit, f.Offset)...)
	if err != nil {
		return page, err
	}
	return page, tx.Commit()
}

// EventGroup loads the received request once, from the first retained delivery.
// Its bodyLimit follows Event. The snapshot keeps the request and deliveries
// together even when retention runs between the two reads.
func (s *Store) EventGroup(ctx context.Context, id int64, bodyLimit int) (*EventGroup, error) {
	tx, err := s.r.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	groups, err := queryEventGroups(ctx, tx, receiptKey+" = ?", id)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, ErrNotFound
	}
	group := &groups[0]
	request, err := readEvent(ctx, tx, group.First.ID, bodyLimit)
	if err != nil {
		return nil, err
	}
	group.First, group.Deliveries[0] = request, request
	return group, tx.Commit()
}

func queryEventGroups(ctx context.Context, db eventReader, selection string, args ...any) ([]EventGroup, error) {
	rows, err := db.QueryContext(ctx, `SELECT `+receiptKey+`, id, coalesce(source,''), coalesce(event_id,''),
		coalesce(received_at,0), coalesce(event_type,''), coalesce(method,'POST'), coalesce(path,''),
		coalesce(endpoint_id,0), coalesce(status,'pending'), coalesce(attempts,0), coalesce(last_error,''), coalesce(acknowledged_at,0),
		coalesce(received_at_ms,0), coalesce(first_sent_at_ms,0)
		FROM events WHERE `+selection+` ORDER BY `+receiptKey+` DESC, id ASC`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var groups []EventGroup
	for rows.Next() {
		var ev Event
		if err := rows.Scan(&ev.ReceiptID, &ev.ID, &ev.Source, &ev.EventID, &ev.ReceivedAt, &ev.EventType, &ev.Method, &ev.Path,
			&ev.EndpointID, &ev.Status, &ev.Attempts, &ev.LastError, &ev.AcknowledgedAt, &ev.ReceivedAtMs, &ev.FirstSentAtMs); err != nil {
			return nil, err
		}
		ev.normalizeRequest()
		if len(groups) == 0 || groups[len(groups)-1].ID != ev.ReceiptID {
			senderID := ev.EventID
			if ev.EndpointID > 0 {
				senderID = strings.TrimSuffix(senderID, "#e"+strconv.FormatInt(ev.EndpointID, 10))
			}
			groups = append(groups, EventGroup{ID: ev.ReceiptID, SenderID: senderID, First: &ev})
		}
		g := &groups[len(groups)-1]
		g.Deliveries = append(g.Deliveries, &ev)
		switch ev.Status {
		case StatusDelivered:
			g.Delivered++
		case StatusRejected:
			if !ev.Filtered() {
				g.Rejected++
			}
		case StatusPending:
			g.Pending++
		}
	}
	return groups, rows.Err()
}
