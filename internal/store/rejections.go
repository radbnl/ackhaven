package store

import (
	"context"
	"database/sql"
	"fmt"
)

// RejectSelected changes only the named deliveries still pending at commit time.
func (s *Store) RejectSelected(ctx context.Context, ids []int64, source string, audit Audit) (int, error) {
	n := 0
	err := s.writeTx(ctx, func(tx *sql.Tx) error {
		for _, id := range ids {
			var name string
			err := tx.QueryRowContext(ctx, `UPDATE events SET status='rejected', last_error=?, locked_until=0
				WHERE id=? AND status='pending' AND (?='' OR source=?) RETURNING coalesce(source,'')`,
				"manually rejected (admin interface)", id, source, source).Scan(&name)
			if err == sql.ErrNoRows {
				continue
			}
			if err != nil {
				return err
			}
			a := audit
			a.Source, a.Details = name, fmt.Sprintf("event %d; %s", id, a.Details)
			if err := insertAudit(ctx, tx, a, 1); err != nil {
				return err
			}
			n++
		}
		return nil
	})
	return n, err
}

func (s *Store) SetAcknowledged(ctx context.Context, id int64, undo bool, a Audit) error {
	return s.writeTx(ctx, func(tx *sql.Tx) error {
		var stamp any = a.At
		if undo {
			stamp = nil
		}
		res, err := tx.ExecContext(ctx, `UPDATE events SET acknowledged_at=? WHERE id=? AND status='rejected'
			AND (acknowledged_at IS NOT NULL)=?`, stamp, id, undo)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil || n == 0 {
			return err
		}
		return insertAudit(ctx, tx, a, n)
	})
}
