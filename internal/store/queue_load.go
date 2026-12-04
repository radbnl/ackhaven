package store

import (
	"context"
	"encoding/json"
)

type QueueLoad struct {
	Source                                    string
	EndpointID, Oldest, HeadDue               int64
	Pending, Ready, Retry, Active, GlobalWait int64
}

// QueueLoads counts every pending row, including those outside the queue page.
// Only row IDs cross the boundary between the live worker and SQLite snapshots.
func (s *Store) QueueLoads(ctx context.Context, now int64, active, globalWait []int64) ([]QueueLoad, error) {
	activeJSON, _ := json.Marshal(active)
	waitJSON, _ := json.Marshal(globalWait)
	rows, err := s.r.QueryContext(ctx, `WITH buckets AS (
		SELECT coalesce(source,'') AS source, coalesce(endpoint_id,0) AS ep,
		CASE WHEN id IN (SELECT value FROM json_each(?)) THEN 'active'
		     WHEN id IN (SELECT value FROM json_each(?)) THEN 'global'
		     WHEN coalesce(next_attempt_at,0) > ? THEN 'retry'
		     ELSE 'ready' END AS state,
		min(id) AS head, min(received_at) AS oldest, count(*) AS n
		FROM events WHERE status='pending' GROUP BY 1, 2, 3
	), queues AS (
		SELECT source, ep, min(head) AS head, coalesce(min(oldest),0) AS oldest, sum(n) AS total,
			sum(iif(state='ready',n,0)) AS ready, sum(iif(state='retry',n,0)) AS retry,
			sum(iif(state='active',n,0)) AS active, sum(iif(state='global',n,0)) AS waiting
		FROM buckets GROUP BY source, ep
	)
	SELECT q.source, q.ep, q.oldest, coalesce(e.next_attempt_at,0), q.total, q.ready, q.retry, q.active, q.waiting
	FROM queues q JOIN events e ON e.id=q.head ORDER BY q.source, q.ep`, string(activeJSON), string(waitJSON), now)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var loads []QueueLoad
	for rows.Next() {
		var q QueueLoad
		if err := rows.Scan(&q.Source, &q.EndpointID, &q.Oldest, &q.HeadDue, &q.Pending, &q.Ready, &q.Retry, &q.Active, &q.GlobalWait); err != nil {
			return nil, err
		}
		loads = append(loads, q)
	}
	return loads, rows.Err()
}
