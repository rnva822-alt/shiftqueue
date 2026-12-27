// Package queue stores leased jobs and their transition history in PostgreSQL.
package queue

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrInvalid  = errors.New("invalid queue input")
	ErrConflict = errors.New("conflicting queue operation")
	ErrNotFound = errors.New("job not found")
	ErrStale    = errors.New("lease lost or expired")
	ErrEmpty    = errors.New("no jobs available")
)

type Input struct {
	Tenant      string          `json:"tenant"`
	Key         string          `json:"key"`
	Payload     json.RawMessage `json:"payload"`
	MaxAttempts int             `json:"max_attempts"`
}

type Job struct {
	ID          string          `json:"id"`
	Tenant      string          `json:"tenant"`
	Key         string          `json:"key"`
	Payload     json.RawMessage `json:"payload"`
	State       string          `json:"state"`
	Attempt     int             `json:"attempt"`
	MaxAttempts int             `json:"max_attempts"`
	Fence       int64           `json:"fence"`
	Worker      string          `json:"worker"`
	LeaseUntil  *time.Time      `json:"lease_until"`
	AvailableAt time.Time       `json:"available_at"`
	CreatedAt   time.Time       `json:"created_at"`
	UpdatedAt   time.Time       `json:"updated_at"`
	LastError   string          `json:"last_error"`
	Result      json.RawMessage `json:"result"`
}

type Event struct {
	ID     int64     `json:"id"`
	JobID  string    `json:"job_id"`
	Kind   string    `json:"kind"`
	At     time.Time `json:"at"`
	Worker string    `json:"worker"`
	Fence  int64     `json:"fence"`
	Detail string    `json:"detail"`
}

type Store struct {
	pool *pgxpool.Pool
}

// New borrows a pool. The caller owns its lifetime and search path.
func New(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

//go:embed migrations/001_queue.sql
var initialSchema string

// Migrate serializes startup in this database and schema only. The DDL and
// version record commit together, including on a brand new installation.
func (s *Store) Migrate(ctx context.Context) error {
	migrations := []string{initialSchema}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
            SELECT pg_advisory_xact_lock(hashtextextended(
                current_database() || ':' || current_schema() || ':shiftqueue', 0))`)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `CREATE TABLE IF NOT EXISTS shiftqueue_migrations (
            version integer PRIMARY KEY CHECK (version > 0),
            applied_at timestamptz NOT NULL DEFAULT clock_timestamp()
        )`)
		if err != nil {
			return err
		}
		var version int
		err = tx.QueryRow(ctx, "SELECT coalesce(max(version), 0) FROM shiftqueue_migrations").Scan(&version)
		if err != nil {
			return err
		}
		if version > len(migrations) {
			return fmt.Errorf("queue schema v%d is newer than supported v%d", version, len(migrations))
		}
		for version < len(migrations) {
			if _, err := tx.Exec(ctx, migrations[version]); err != nil {
				return fmt.Errorf("apply queue migration %d: %w", version+1, err)
			}
			version++
			if _, err := tx.Exec(ctx, "INSERT INTO shiftqueue_migrations(version) VALUES ($1)", version); err != nil {
				return err
			}
		}
		return nil
	})
}

func (s *Store) transaction(ctx context.Context, fn func(pgx.Tx) error) error {
	// Claim and Enqueue rely on fresh snapshots after waiting for locks.
	opts := pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
	return pgx.BeginTxFunc(ctx, s.pool, opts, fn)
}

var (
	validName = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)
	validKey  = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,128}$`)
	validID   = regexp.MustCompile(`(?i)^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
)

func validateID(id string) error {
	if !validID.MatchString(id) {
		return fmt.Errorf("%w: expected a UUID", ErrInvalid)
	}
	return nil
}

// PostgreSQL jsonb rejects some valid JSON, including escaped null characters
// and numbers outside its numeric range. Treat these as input errors.
func jsonError(err error) error {
	var problem *pgconn.PgError
	if errors.As(err, &problem) {
		switch problem.Code {
		case "22P02", "22P05", "22003", "22021":
			return fmt.Errorf("%w: JSON cannot be stored in PostgreSQL", ErrInvalid)
		}
	}
	return err
}

func record(ctx context.Context, tx pgx.Tx, jobID, kind, worker string, fence int64, detail string) error {
	_, err := tx.Exec(ctx, `INSERT INTO job_events(job_id, kind, worker, fence, detail)
        VALUES ($1, $2, $3, $4, $5)`, jobID, kind, worker, fence, detail)
	return err
}
