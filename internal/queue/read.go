package queue

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

const jobFields = `id::text, tenant, idempotency_key, payload, state, attempt,
    max_attempts, fence, worker, lease_until, available_at, created_at, updated_at, last_error, result`

func scanJob(row pgx.Row) (Job, error) {
	var j Job
	err := row.Scan(&j.ID, &j.Tenant, &j.Key, &j.Payload, &j.State, &j.Attempt,
		&j.MaxAttempts, &j.Fence, &j.Worker, &j.LeaseUntil, &j.AvailableAt,
		&j.CreatedAt, &j.UpdatedAt, &j.LastError, &j.Result)
	if err != nil {
		return Job{}, err
	}
	j.CreatedAt = j.CreatedAt.UTC()
	j.AvailableAt = j.AvailableAt.UTC()
	j.UpdatedAt = j.UpdatedAt.UTC()
	if j.LeaseUntil != nil {
		t := j.LeaseUntil.UTC()
		j.LeaseUntil = &t
	}
	return j, nil
}

func (s *Store) Get(ctx context.Context, id string) (Job, error) {
	if err := validateID(id); err != nil {
		return Job{}, err
	}
	j, err := scanJob(s.pool.QueryRow(ctx, "SELECT "+jobFields+" FROM jobs WHERE id=$1", id))
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, ErrNotFound
	}
	return j, err
}

// List returns the newest jobs first. An empty tenant selects all tenants.
func (s *Store) List(ctx context.Context, tenant string, limit int) ([]Job, error) {
	if tenant != "" && !validName.MatchString(tenant) {
		return nil, fmt.Errorf("%w: tenant", ErrInvalid)
	}
	if limit < 1 || limit > 200 {
		return nil, fmt.Errorf("%w: limit must be 1..200", ErrInvalid)
	}
	query := "SELECT " + jobFields + " FROM jobs"
	args := []any{limit}
	if tenant != "" {
		query += " WHERE tenant=$2"
		args = append(args, tenant)
	}
	rows, err := s.pool.Query(ctx, query+" ORDER BY created_at DESC, id DESC LIMIT $1", args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Job, error) {
		return scanJob(row)
	})
}

// Events orders transitions by journal ID. Every committed job has an
// enqueued event, so an empty stream means the job does not exist.
func (s *Store) Events(ctx context.Context, id string) ([]Event, error) {
	if err := validateID(id); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `
        SELECT id, job_id::text, kind, at, worker, fence, detail
        FROM job_events WHERE job_id=$1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	events, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Event, error) {
		var event Event
		err := row.Scan(&event.ID, &event.JobID, &event.Kind, &event.At, &event.Worker,
			&event.Fence, &event.Detail)
		event.At = event.At.UTC()
		return event, err
	})
	if err != nil {
		return nil, err
	}
	if len(events) == 0 {
		return nil, ErrNotFound
	}
	return events, nil
}

func (s *Store) Counts(ctx context.Context) (map[string]int64, error) {
	rows, err := s.pool.Query(ctx, "SELECT state, count(*) FROM jobs GROUP BY state")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := map[string]int64{"queued": 0, "running": 0, "succeeded": 0, "dead": 0}
	for rows.Next() {
		var state string
		var count int64
		if err := rows.Scan(&state, &count); err != nil {
			return nil, err
		}
		counts[state] = count
	}
	return counts, rows.Err()
}
