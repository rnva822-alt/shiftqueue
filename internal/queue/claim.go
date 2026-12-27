package queue

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Find an eligible tenant in least-recently-dispatched order. An expired
// lease needs attention even if no new work exists and the tenant is full.
// NO KEY UPDATE excludes other dispatchers but stays compatible with the
// foreign-key checks taken by enqueues for this tenant.
const nextTenant = `
    SELECT t.tenant, t.concurrency_limit
    FROM tenants t
    WHERE t.tenant <> ALL($1::text[]) AND (
        EXISTS (
            SELECT 1 FROM jobs j WHERE j.tenant=t.tenant AND j.state='running'
                AND j.lease_until <= statement_timestamp()
        ) OR (
            EXISTS (
                SELECT 1 FROM jobs j WHERE j.tenant=t.tenant AND j.state='queued'
                    AND j.available_at <= statement_timestamp()
            )
            AND (SELECT count(*) FROM jobs j
                WHERE j.tenant=t.tenant AND j.state='running') < t.concurrency_limit
        )
    )
    ORDER BY t.last_dispatch, t.tenant
    LIMIT 1 FOR NO KEY UPDATE OF t SKIP LOCKED`

// Only claims can take a slot. Recount after acquiring the tenant lock,
// because another transaction may have filled the last slot since the first
// statement took its snapshot. Concurrent worker updates can only free slots.
const takeReadyJob = `
    UPDATE jobs
    SET state='running', worker=$3, attempt=attempt+1, fence=fence+1,
        lease_until=statement_timestamp() + $4::bigint * interval '1 microsecond',
        updated_at=statement_timestamp()
    WHERE id = (
        SELECT id FROM jobs
        WHERE tenant=$1 AND state='queued' AND available_at <= statement_timestamp()
        ORDER BY available_at, id
        LIMIT 1 FOR UPDATE SKIP LOCKED
    ) AND (SELECT count(*) FROM jobs WHERE tenant=$1 AND state='running') < $2
    RETURNING ` + jobFields

// Claim reserves one command. ErrEmpty is a polling result: other dispatchers
// may temporarily own all eligible tenant locks.
func (s *Store) Claim(ctx context.Context, worker string, ttl time.Duration) (Job, error) {
	if !validName.MatchString(worker) || ttl < time.Microsecond {
		return Job{}, fmt.Errorf("%w: invalid worker or lease duration", ErrInvalid)
	}
	skipped := []string{}
	for {
		var job Job
		var tenant string
		err := s.transaction(ctx, func(tx pgx.Tx) error {
			var limit int
			err := tx.QueryRow(ctx, nextTenant, skipped).Scan(&tenant, &limit)
			if errors.Is(err, pgx.ErrNoRows) {
				return ErrEmpty
			}
			if err != nil {
				return err
			}
			if err := recoverExpired(ctx, tx, tenant); err != nil {
				return err
			}
			job, err = scanJob(tx.QueryRow(ctx, takeReadyJob, tenant, limit, worker, ttl.Microseconds()))
			if errors.Is(err, pgx.ErrNoRows) {
				// Commit any dead letters even without a replacement.
				return nil
			}
			if err != nil {
				return err
			}
			_, err = tx.Exec(ctx, `
                UPDATE tenants SET last_dispatch=nextval('tenant_dispatch_seq')
                WHERE tenant=$1`, tenant)
			if err != nil {
				return err
			}
			return record(ctx, tx, job.ID, "claimed", worker, job.Fence, "")
		})
		if err != nil {
			return Job{}, err
		}
		if job.ID != "" {
			return job, nil
		}
		// A worker might hold a lock on this tenant's only overdue job.
		// Do not let that tenant block eligible jobs in the rest of the queue.
		skipped = append(skipped, tenant)
	}
}

type expiration struct {
	id, worker, state string
	fence             int64
}

func recoverExpired(ctx context.Context, tx pgx.Tx, tenant string) error {
	// Never wait behind a worker updating its lease. Keep locked rows in
	// the running count until the next poll, avoiding accidental overbooking.
	rows, err := tx.Query(ctx, `
        WITH overdue AS (
            SELECT id, worker FROM jobs
            WHERE tenant=$1 AND state='running' AND lease_until <= statement_timestamp()
            ORDER BY lease_until, id FOR UPDATE SKIP LOCKED
        )
        UPDATE jobs AS j
        SET state=CASE WHEN j.attempt >= j.max_attempts THEN 'dead' ELSE 'queued' END,
            available_at=j.lease_until, lease_until=NULL, worker='',
            last_error='lease expired', updated_at=statement_timestamp()
        FROM overdue AS o WHERE j.id=o.id
        RETURNING j.id::text, o.worker, j.state, j.fence`, tenant)
	if err != nil {
		return err
	}
	expired, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (expiration, error) {
		var e expiration
		err := row.Scan(&e.id, &e.worker, &e.state, &e.fence)
		return e, err
	})
	if err != nil {
		return err
	}
	for _, e := range expired {
		if err := record(ctx, tx, e.id, "expired", e.worker, e.fence, "lease expired"); err != nil {
			return err
		}
		if e.state == "dead" {
			if err := record(ctx, tx, e.id, "dead", e.worker, e.fence, "attempt budget exhausted"); err != nil {
				return err
			}
		}
	}
	return nil
}
