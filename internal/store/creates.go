package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"

	"sandbox-manager/internal/core"
)

// PendingCreates reads one opaque create intent per backing. Acquire
// serializes with every old-term change through the leader row.
func (s *Store) PendingCreates(ctx context.Context, instance string) (map[string]string, error) {
	rows, err := s.pool.Query(ctx, "SELECT runtime, intent FROM pending_creates WHERE instance = $1", instance)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	pending := map[string]string{}
	for rows.Next() {
		var runtime, intent string
		if err := rows.Scan(&runtime, &intent); err != nil {
			return nil, err
		}
		pending[runtime] = intent
	}
	return pending, rows.Err()
}

// SetCreate records the request before POST, or clears only that request
// after resolution. The lock spans the database change, never the HTTP call.
func (s *Store) SetCreate(ctx context.Context, instance, runtime, intent string, resolved bool) error {
	term := s.term.Load()
	if term == 0 {
		return core.ErrDeposed
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var live bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT FROM leader WHERE `+fence+`
			AND expires_at > clock_timestamp() FOR SHARE)`, s.replica, term).Scan(&live); err != nil {
			return err
		}
		if !live {
			return core.ErrDeposed
		}
		if resolved {
			_, err := tx.Exec(ctx, `DELETE FROM pending_creates
				WHERE instance = $1 AND runtime = $2 AND intent = $3`, instance, runtime, intent)
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO pending_creates (instance, runtime, intent)
			VALUES ($1, $2, $3) ON CONFLICT (instance, runtime)
			DO UPDATE SET intent = excluded.intent WHERE pending_creates.intent = excluded.intent`, instance, runtime, intent)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return errors.New("a different sandbox create is already pending")
		}
		return nil
	})
}

// LeaderTerm supplies the term acquired by this replica for the service barrier.
func (s *Store) LeaderTerm() int64 { return s.term.Load() }
