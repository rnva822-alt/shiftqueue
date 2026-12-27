// Command exercise shows a real lease expiring and a late write being fenced.
// It runs the queue in a private PostgreSQL schema without a server or worker process.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	err := run(ctx)
	stop()
	if err != nil {
		fmt.Fprintln(os.Stderr, "exercise failed:", err)
		os.Exit(1)
	}
	fmt.Println("PASS  Only the current lease holder committed a result.")
}

func run(parent context.Context) (err error) {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()

	admin, err := pgx.ConnectConfig(ctx, cfg.ConnConfig.Copy())
	if err != nil {
		return fmt.Errorf("connect to PostgreSQL: %w", err)
	}
	defer admin.Close(context.Background())

	schema := "shiftqueue_demo_" + strings.ToLower(rand.Text())
	identifier := pgx.Identifier{schema}.Sanitize()
	// Never adopt an existing schema. Register cleanup only after this
	// invocation successfully creates its own namespace.
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+identifier); err != nil {
		return fmt.Errorf("create isolated schema: %w", err)
	}
	fmt.Println("Created private schema", schema)
	defer func() {
		// An interrupt or a deadline should not cancel cleanup.
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, dropErr := admin.Exec(cleanup, "DROP SCHEMA "+identifier+" CASCADE"); dropErr != nil {
			err = errors.Join(err, fmt.Errorf("drop schema %s: %w", schema, dropErr))
			return
		}
		fmt.Println("Removed private schema", schema)
	}()

	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		var current string
		if err := conn.QueryRow(ctx, "SELECT current_schema()").Scan(&current); err != nil {
			return err
		}
		if current != schema {
			return errors.New("unexpected search path, refusing to run the exercise")
		}
		return nil
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return err
	}
	defer pool.Close()
	store := queue.New(pool)
	if err := store.Migrate(ctx); err != nil {
		return fmt.Errorf("migrate demo schema: %w", err)
	}
	return demonstrate(ctx, store)
}

func demonstrate(ctx context.Context, store *queue.Store) error {
	job, duplicate, err := store.Enqueue(ctx, queue.Input{
		Tenant:      "acme",
		Key:         "invoice-42",
		Payload:     json.RawMessage(`{"label":"Invoice 42"}`),
		MaxAttempts: 2,
	})
	if err != nil {
		return fmt.Errorf("enqueue invoice: %w", err)
	}
	if duplicate {
		return errors.New("a new schema unexpectedly contained this invoice")
	}
	fmt.Printf("Queued Invoice 42    job=%s\n", job.ID)

	first, err := store.Claim(ctx, "worker-a", time.Second)
	if err != nil {
		return fmt.Errorf("first claim: %w", err)
	}
	if first.ID != job.ID || first.Attempt != 1 || first.LeaseUntil == nil {
		return errors.New("unexpected first lease")
	}
	fmt.Printf("worker-a claimed     attempt=%d  fence=%d  lease=1s\n", first.Attempt, first.Fence)
	fmt.Println("worker-a stalled     No heartbeats. Waiting for PostgreSQL to expire the lease.")

	second, err := waitForRecovery(ctx, store)
	if err != nil {
		return fmt.Errorf("recover expired lease: %w", err)
	}
	if second.ID != first.ID || second.Attempt != 2 || second.Fence <= first.Fence ||
		second.UpdatedAt.Before(*first.LeaseUntil) {
		return errors.New("recovery did not issue a fresh lease after expiry")
	}
	fmt.Printf("worker-b reclaimed   attempt=%d  fence=%d\n", second.Attempt, second.Fence)

	err = store.Complete(ctx, job.ID, "worker-a", first.Fence, json.RawMessage(`{"by":"worker-a"}`))
	if !errors.Is(err, queue.ErrStale) {
		return fmt.Errorf("late completion: expected ErrStale, got %v", err)
	}
	fmt.Printf("worker-a rejected    fence=%d  ErrStale\n", first.Fence)

	err = store.Complete(ctx, job.ID, "worker-b", second.Fence, json.RawMessage(`{"by":"worker-b"}`))
	if err != nil {
		return fmt.Errorf("worker-b completion: %w", err)
	}
	final, err := store.Get(ctx, job.ID)
	if err != nil {
		return fmt.Errorf("read committed result: %w", err)
	}
	var result struct {
		By string `json:"by"`
	}
	if json.Unmarshal(final.Result, &result) != nil || result.By != "worker-b" ||
		final.State != "succeeded" || final.Fence != second.Fence || final.LeaseUntil != nil {
		return errors.New("unexpected final state or result")
	}
	fmt.Printf("worker-b committed   state=%s  result=%s\n", final.State, final.Result)
	return verifyJournal(ctx, store, job.ID, first.Fence, second.Fence)
}

// Poll through the public queue API. Neither the host clock nor a direct
// SQL edit decides when the second worker can acquire the job.
func waitForRecovery(ctx context.Context, store *queue.Store) (queue.Job, error) {
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		next, err := store.Claim(ctx, "worker-b", 10*time.Second)
		if !errors.Is(err, queue.ErrEmpty) {
			return next, err
		}
		select {
		case <-ctx.Done():
			return queue.Job{}, ctx.Err()
		case <-ticker.C:
		}
	}
}

func verifyJournal(ctx context.Context, store *queue.Store, jobID string, first, second int64) error {
	events, err := store.Events(ctx, jobID)
	if err != nil {
		return fmt.Errorf("read journal: %w", err)
	}
	want := []struct {
		kind, worker string
		fence        int64
	}{
		{"enqueued", "", 0},
		{"claimed", "worker-a", first},
		{"expired", "worker-a", first},
		{"claimed", "worker-b", second},
		{"succeeded", "worker-b", second},
	}
	if len(events) != len(want) {
		return fmt.Errorf("journal has %d events, expected %d", len(events), len(want))
	}
	kinds := make([]string, len(events))
	for i, event := range events {
		expected := want[i]
		if event.JobID != jobID || event.Kind != expected.kind || event.Worker != expected.worker ||
			event.Fence != expected.fence || (i > 0 && event.ID <= events[i-1].ID) {
			return fmt.Errorf("unexpected journal event %d: %+v", i+1, event)
		}
		kinds[i] = event.Kind
	}
	fmt.Println("Verified journal    ", strings.Join(kinds, " -> "))
	return nil
}
