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

// Snapshot separates scheduled work from runnable backlog without using
// tenant or job identifiers as metric labels. Due jobs can still wait for a slot.
type Snapshot struct {
	States           map[string]int64
	Due, Expired     int64
	OldestDueSeconds float64
}

// Snapshot takes all measurements at one database clock instant and MVCC
// snapshot. An expired lease stays in running until a worker recovers it.
func (s *Store) Snapshot(ctx context.Context) (Snapshot, error) {
	var m Snapshot
	var queued, running, succeeded, dead int64
	err := s.pool.QueryRow(ctx, `
        SELECT count(*) FILTER (WHERE state = 'queued'),
               count(*) FILTER (WHERE state = 'running'),
               count(*) FILTER (WHERE state = 'succeeded'),
               count(*) FILTER (WHERE state = 'dead'),
               count(*) FILTER (WHERE state = 'queued' AND available_at <= statement_timestamp()),
               count(*) FILTER (WHERE state = 'running' AND lease_until <= statement_timestamp()),
               COALESCE(EXTRACT(EPOCH FROM (statement_timestamp() -
                   (min(available_at) FILTER (WHERE state = 'queued'
                       AND available_at <= statement_timestamp())))), 0)::double precision
        FROM jobs`).Scan(&queued, &running, &succeeded, &dead, &m.Due, &m.Expired, &m.OldestDueSeconds)
	if err != nil {
		return Snapshot{}, err
	}
	m.States = map[string]int64{
		"queued": queued, "running": running, "succeeded": succeeded, "dead": dead,
	}
	return m, nil
}

func (s *Store) Counts(ctx context.Context) (map[string]int64, error) {
	snapshot, err := s.Snapshot(ctx)
	return snapshot.States, err
}
