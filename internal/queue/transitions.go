package queue

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// Lock first, check time in a fresh statement second. A statement that
// waited for another writer could otherwise use its pre-wait timestamp to
// accept an already expired lease.
func lockJob(ctx context.Context, tx pgx.Tx, id string) (state, worker string, fence int64, err error) {
	err = tx.QueryRow(ctx, "SELECT state, worker, fence FROM jobs WHERE id=$1 FOR UPDATE", id).
		Scan(&state, &worker, &fence)
	if errors.Is(err, pgx.ErrNoRows) {
		err = ErrNotFound
	}
	return
}

func (s *Store) withLease(ctx context.Context, id, worker string, fence int64, apply func(pgx.Tx) error) error {
	if err := validateID(id); err != nil {
		return err
	}
	if !validName.MatchString(worker) {
		return fmt.Errorf("%w: invalid worker", ErrInvalid)
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		state, owner, current, err := lockJob(ctx, tx, id)
		if err != nil {
			return err
		}
		if state != "running" || owner != worker || current != fence {
			return ErrStale
		}
		return apply(tx)
	})
}

// Heartbeat renews a live lease from the database clock. Renewals are not
// state transitions and do not add journal entries.
func (s *Store) Heartbeat(ctx context.Context, id, worker string, fence int64, ttl time.Duration) error {
	if ttl < time.Microsecond {
		return fmt.Errorf("%w: lease must last at least one microsecond", ErrInvalid)
	}
	return s.withLease(ctx, id, worker, fence, func(tx pgx.Tx) error {
		result, err := tx.Exec(ctx, `
            UPDATE jobs SET updated_at=statement_timestamp(),
                lease_until=statement_timestamp() + $2::bigint * interval '1 microsecond'
            WHERE id=$1 AND lease_until > statement_timestamp()`, id, ttl.Microseconds())
		if err != nil {
			return err
		}
		if result.RowsAffected() != 1 {
			return ErrStale
		}
		return nil
	})
}

// Complete publishes a JSON result only while the caller owns this attempt.
func (s *Store) Complete(ctx context.Context, id, worker string, fence int64, result json.RawMessage) error {
	if result != nil && (!utf8.Valid(result) || !json.Valid(result)) {
		return fmt.Errorf("%w: invalid JSON result", ErrInvalid)
	}
	return s.withLease(ctx, id, worker, fence, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, `
            UPDATE jobs SET state='succeeded', result=$2::jsonb,
                worker='', lease_until=NULL, last_error='', updated_at=statement_timestamp()
            WHERE id=$1 AND lease_until > statement_timestamp()`, id, result)
		if err != nil {
			return jsonError(err)
		}
		if tag.RowsAffected() != 1 {
			return ErrStale
		}
		return record(ctx, tx, id, "succeeded", worker, fence, "")
	})
}

// Fail schedules a retry after 1, 2, 4, 8, 16 or 32 seconds. The last
// permitted attempt goes directly to the dead-letter state.
func (s *Store) Fail(ctx context.Context, id, worker string, fence int64, reason string) error {
	if !utf8.ValidString(reason) || strings.ContainsRune(reason, 0) {
		return fmt.Errorf("%w: invalid failure text", ErrInvalid)
	}
	return s.withLease(ctx, id, worker, fence, func(tx pgx.Tx) error {
		var state string
		err := tx.QueryRow(ctx, `
            UPDATE jobs
            SET state=CASE WHEN attempt >= max_attempts THEN 'dead' ELSE 'queued' END,
                available_at=statement_timestamp() + CASE WHEN attempt >= max_attempts
                    THEN interval '0 seconds'
                    ELSE (1 << least(attempt-1, 5)) * interval '1 second' END,
                last_error=$2, worker='', lease_until=NULL, updated_at=statement_timestamp()
            WHERE id=$1 AND lease_until > statement_timestamp()
            RETURNING state`, id, reason).Scan(&state)
		if errors.Is(err, pgx.ErrNoRows) {
			return ErrStale
		}
		if err != nil {
			return err
		}
		if err := record(ctx, tx, id, "failed", worker, fence, reason); err != nil {
			return err
		}
		if state == "dead" {
			return record(ctx, tx, id, "dead", worker, fence, "attempt budget exhausted")
		}
		return nil
	})
}

// Replay gives a dead job a fresh attempt budget, preserving the fence and
// history so an old worker can never write into a subsequent execution.
func (s *Store) Replay(ctx context.Context, id string) (Job, error) {
	if err := validateID(id); err != nil {
		return Job{}, err
	}
	var job Job
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		state, _, fence, err := lockJob(ctx, tx, id)
		if err != nil {
			return err
		}
		if state != "dead" {
			return fmt.Errorf("%w: only dead jobs can be replayed", ErrConflict)
		}
		job, err = scanJob(tx.QueryRow(ctx, `
            UPDATE jobs SET state='queued', attempt=0, last_error='', result=NULL,
                available_at=statement_timestamp(), updated_at=statement_timestamp()
            WHERE id=$1 RETURNING `+jobFields, id))
		if err != nil {
			return err
		}
		return record(ctx, tx, id, "replayed", "", fence, "attempts reset")
	})
	if err != nil {
		return Job{}, err
	}
	return job, nil
}
