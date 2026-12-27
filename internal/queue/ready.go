package queue

import "context"

// Ready checks that the jobs table is readable without aggregating its history.
// Exec accepts a successful query even when the queue has no rows.
func (s *Store) Ready(ctx context.Context) error {
	_, err := s.pool.Exec(ctx, "SELECT 1 FROM jobs LIMIT 1")
	return err
}
