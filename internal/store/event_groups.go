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

// ListEventGroups pages matching receipts, then loads all of their deliveries
// in the same SQLite snapshot, including siblings outside the status filter.
func (s *Store) ListEventGroups(ctx context.Context, f EventFilter) ([]EventGroup, error) {
	where, args := f.conditions()
	const receipt = "COALESCE(receipt_id, id)"
	rows, err := s.r.QueryContext(ctx, `SELECT `+receipt+`, id, coalesce(source,''), coalesce(event_id,''),
		coalesce(received_at,0), coalesce(event_type,''), coalesce(method,'POST'), coalesce(path,''),
		coalesce(endpoint_id,0), coalesce(status,'pending'), coalesce(attempts,0), coalesce(last_error,'')
		FROM events WHERE `+receipt+` IN (
			SELECT DISTINCT `+receipt+` FROM events WHERE `+where+`
			ORDER BY `+receipt+` DESC LIMIT ? OFFSET ?
		) ORDER BY `+receipt+` DESC, id ASC`, append(args, f.Limit, f.Offset)...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var groups []EventGroup
	for rows.Next() {
		var id int64
		var ev Event
		if err := rows.Scan(&id, &ev.ID, &ev.Source, &ev.EventID, &ev.ReceivedAt, &ev.EventType, &ev.Method, &ev.Path,
			&ev.EndpointID, &ev.Status, &ev.Attempts, &ev.LastError); err != nil {
			return nil, err
		}
		ev.normalizeRequest()
		if len(groups) == 0 || groups[len(groups)-1].ID != id {
			senderID := ev.EventID
			if ev.EndpointID > 0 {
				senderID = strings.TrimSuffix(senderID, "#e"+strconv.FormatInt(ev.EndpointID, 10))
			}
			groups = append(groups, EventGroup{ID: id, SenderID: senderID, First: &ev})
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
