package queue

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

func (in Input) validate() error {
	switch {
	case !validName.MatchString(in.Tenant):
		return fmt.Errorf("%w: tenant must contain 1..64 letters, digits, underscores or hyphens", ErrInvalid)
	case !validKey.MatchString(in.Key):
		return fmt.Errorf("%w: key must contain 1..128 letters, digits, underscores or hyphens", ErrInvalid)
	case in.MaxAttempts < 1 || in.MaxAttempts > 10:
		return fmt.Errorf("%w: max_attempts must be 1..10", ErrInvalid)
	case len(in.Payload) > 32*1024 || !utf8.Valid(in.Payload) || !json.Valid(in.Payload) ||
		!bytes.HasPrefix(bytes.TrimSpace(in.Payload), []byte("{")):
		return fmt.Errorf("%w: payload must be a JSON object up to 32 KiB", ErrInvalid)
	}
	return nil
}

// Enqueue returns duplicate=true only if the client supplied the same job
// definition for an existing (tenant, key), regardless of the current state.
func (s *Store) Enqueue(ctx context.Context, in Input) (Job, bool, error) {
	if in.MaxAttempts == 0 {
		in.MaxAttempts = 3
	}
	if err := in.validate(); err != nil {
		return Job{}, false, err
	}
	var job Job
	var duplicate bool
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, "INSERT INTO tenants(tenant) VALUES ($1) ON CONFLICT DO NOTHING", in.Tenant)
		if err != nil {
			return err
		}
		args := []any{in.Tenant, in.Key, in.Payload, in.MaxAttempts}
		job, err = scanJob(tx.QueryRow(ctx, `
            INSERT INTO jobs(tenant, idempotency_key, payload, max_attempts)
            VALUES ($1, $2, $3::jsonb, $4)
            ON CONFLICT (tenant, idempotency_key) DO NOTHING
            RETURNING `+jobFields, args...))
		if err == nil {
			return record(ctx, tx, job.ID, "enqueued", "", job.Fence, "")
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return jsonError(err)
		}

		// ON CONFLICT can wait for an insert invisible to its own snapshot.
		// A separate statement sees the committed winner. Compare JSONB
		// structurally so whitespace and object key order are immaterial.
		job, err = scanJob(tx.QueryRow(ctx, `
            SELECT `+jobFields+` FROM jobs
            WHERE tenant=$1 AND idempotency_key=$2 AND payload=$3::jsonb AND max_attempts=$4`, args...))
		if errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("%w: key already used for different input", ErrConflict)
		}
		duplicate = true
		return jsonError(err)
	})
	if err != nil {
		return Job{}, false, err
	}
	return job, duplicate, nil
}
