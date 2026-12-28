package queue

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each test gets a private schema. No connection in the pool can resolve
// names in public, including when it is opened after the migrations ran.
func isolatedStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	url := os.Getenv("TEST_DATABASE_URL")
	if url == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	admin, err := pgx.Connect(ctx, url)
	requireError(t, err, nil)
	t.Cleanup(func() { _ = admin.Close(context.Background()) })

	schema := "sq_test_" + strings.ToLower(rand.Text())
	name := pgx.Identifier{schema}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+name)
	requireError(t, err, nil)
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+name+" CASCADE"); err != nil {
			t.Errorf("clean up private schema: %v", err)
		}
	})

	cfg, err := pgxpool.ParseConfig(url)
	requireError(t, err, nil)
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.ConnConfig.RuntimeParams["timezone"] = "Pacific/Auckland"
	cfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	requireError(t, err, nil)
	t.Cleanup(pool.Close)
	return New(pool), ctx
}

func testStore(t *testing.T) (*Store, context.Context) {
	t.Helper()
	s, ctx := isolatedStore(t)
	requireError(t, s.Migrate(ctx), nil)
	return s, ctx
}

// Start all callers at one barrier. Report failures on the test goroutine.
func parallelCalls(n int, fn func(int) error) []error {
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	ready.Add(n)
	done.Add(n)
	results := make([]error, n)
	for i := range n {
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			results[i] = fn(i)
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	return results
}

func enqueue(t *testing.T, ctx context.Context, s *Store, tenant, key string, max int) Job {
	t.Helper()
	job, duplicate, err := s.Enqueue(ctx, Input{
		Tenant: tenant, Key: key, Payload: json.RawMessage(`{"label":"sample"}`), MaxAttempts: max,
	})
	requireError(t, err, nil)
	if duplicate || job.ID == "" || job.State != "queued" || job.Fence != 0 || job.Attempt != 0 {
		t.Fatalf("unexpected new job: %+v", job)
	}
	return job
}

func claim(t *testing.T, ctx context.Context, s *Store, worker string) Job {
	t.Helper()
	job, err := s.Claim(ctx, worker, time.Minute)
	requireError(t, err, nil)
	if job.State != "running" || job.Worker != worker || job.LeaseUntil == nil ||
		job.LeaseUntil.Location() != time.UTC || job.Fence < 1 {
		t.Fatalf("invalid lease: %+v", job)
	}
	return job
}

func get(t *testing.T, ctx context.Context, s *Store, id string) Job {
	t.Helper()
	job, err := s.Get(ctx, id)
	requireError(t, err, nil)
	return job
}

func history(t *testing.T, ctx context.Context, s *Store, id string, kinds ...string) []Event {
	t.Helper()
	events, err := s.Events(ctx, id)
	requireError(t, err, nil)
	var got []string
	var last int64
	for _, e := range events {
		if e.JobID != id || e.ID <= last || e.At.Location() != time.UTC {
			t.Fatalf("invalid event: %+v", e)
		}
		got = append(got, e.Kind)
		last = e.ID
	}
	if !slices.Equal(got, kinds) {
		t.Fatalf("journal %v, want %v", got, kinds)
	}
	return events
}

func TestConcurrentMigrations(t *testing.T) {
	s, ctx := isolatedStore(t)
	for _, err := range parallelCalls(8, func(_ int) error { return s.Migrate(ctx) }) {
		requireError(t, err, nil)
	}
	var versions int
	err := s.pool.QueryRow(ctx, "SELECT count(*) FROM shiftqueue_migrations").Scan(&versions)
	requireError(t, err, nil)
	if versions != 1 {
		t.Fatalf("got %d versions after first startup", versions)
	}
	job := enqueue(t, ctx, s, "alpha", "one", 3)
	requireError(t, s.Migrate(ctx), nil)
	history(t, ctx, s, job.ID, "enqueued")
}

func TestConcurrentIdempotencyAndJSONEquality(t *testing.T) {
	s, ctx := testStore(t)
	original := Input{Tenant: "one", Key: "invoice-9", Payload: json.RawMessage(`{"n":1,"tag":"a"}`)}
	const clients = 20
	jobs := make([]Job, clients)
	duplicates := make([]bool, clients)
	errs := parallelCalls(clients, func(i int) error {
		in := original
		if i%2 == 1 {
			in.Payload = json.RawMessage(` { "tag":"a", "n":1.0 } `)
			in.MaxAttempts = 3
		}
		var err error
		jobs[i], duplicates[i], err = s.Enqueue(ctx, in)
		return err
	})
	created := 0
	for i, err := range errs {
		requireError(t, err, nil)
		if !duplicates[i] {
			created++
		}
		if jobs[i].ID != jobs[0].ID || jobs[i].MaxAttempts != 3 {
			t.Fatalf("different winner for client %d: %+v", i, jobs[i])
		}
	}
	if created != 1 {
		t.Fatalf("created %d times", created)
	}
	history(t, ctx, s, jobs[0].ID, "enqueued")
	changed := original
	changed.MaxAttempts = 4
	_, _, err := s.Enqueue(ctx, changed)
	requireError(t, err, ErrConflict)
	changed = original
	changed.Payload = json.RawMessage(`{"n":1,"tag":"b"}`)
	_, _, err = s.Enqueue(ctx, changed)
	requireError(t, err, ErrConflict)
	changed.Tenant = "two"
	_, duplicate, err := s.Enqueue(ctx, changed)
	requireError(t, err, nil)
	if duplicate {
		t.Fatal("key leaked across tenants")
	}
	changed.Key = "escaped-null"
	changed.Payload = json.RawMessage(`{"tag":"\u0000"}`)
	_, _, err = s.Enqueue(ctx, changed)
	requireError(t, err, ErrInvalid)

	running := claim(t, ctx, s, "worker")
	requireError(t, s.Complete(ctx, running.ID, "worker", running.Fence, nil), nil)
	completed, duplicate, err := s.Enqueue(ctx, original)
	requireError(t, err, nil)
	if !duplicate || completed.ID != running.ID || completed.State != "succeeded" {
		t.Fatalf("lost completed result on retry: %+v", completed)
	}
	history(t, ctx, s, running.ID, "enqueued", "claimed", "succeeded")
}

func TestReadsAndMissingJobs(t *testing.T) {
	s, ctx := testStore(t)
	const missing = "00000000-0000-0000-0000-000000000000"
	_, err := s.Get(ctx, missing)
	requireError(t, err, ErrNotFound)
	_, err = s.Events(ctx, missing)
	requireError(t, err, ErrNotFound)
	_, err = s.Replay(ctx, missing)
	requireError(t, err, ErrNotFound)
	requireError(t, s.Fail(ctx, missing, "w", 1, "retry"), ErrNotFound)
	empty, err := s.List(ctx, "", 1)
	requireError(t, err, nil)
	if empty == nil || len(empty) != 0 {
		t.Fatal("empty list must encode as []")
	}
	first := enqueue(t, ctx, s, "a", "1", 1)
	enqueue(t, ctx, s, "b", "2", 1)
	newest := enqueue(t, ctx, s, "b", "3", 1)
	_, err = s.Replay(ctx, first.ID)
	requireError(t, err, ErrConflict)
	jobs, err := s.List(ctx, "", 2)
	requireError(t, err, nil)
	if len(jobs) != 2 || jobs[0].ID != newest.ID || jobs[1].Tenant != "b" ||
		jobs[0].CreatedAt.Location() != time.UTC || jobs[0].AvailableAt.Location() != time.UTC ||
		jobs[0].UpdatedAt.Location() != time.UTC {
		t.Fatalf("bad newest-first list or timezone: %+v", jobs)
	}
	jobs, err = s.List(ctx, "a", 200)
	requireError(t, err, nil)
	if len(jobs) != 1 || jobs[0].ID != first.ID {
		t.Fatalf("bad tenant filter: %+v", jobs)
	}
	claim(t, ctx, s, "one")
	counts, err := s.Counts(ctx)
	requireError(t, err, nil)
	if len(counts) != 4 || counts["running"] != 1 || counts["queued"] != 2 ||
		counts["dead"] != 0 || counts["succeeded"] != 0 {
		t.Fatalf("incorrect counts %v", counts)
	}
}

func TestTenantTurnsRespectCaps(t *testing.T) {
	s, ctx := testStore(t)
	for _, tenant := range []string{"a", "b", "c"} {
		for i := range 3 {
			enqueue(t, ctx, s, tenant, fmt.Sprint(i), 3)
		}
	}
	_, err := s.pool.Exec(ctx, "UPDATE tenants SET concurrency_limit=1 WHERE tenant='b'")
	requireError(t, err, nil)
	var running []Job
	for i, want := range []string{"a", "b", "c", "a", "c"} {
		got := claim(t, ctx, s, fmt.Sprintf("w%d", i))
		if got.Tenant != want {
			t.Fatalf("turn %d went to %s, want %s", i+1, got.Tenant, want)
		}
		running = append(running, got)
	}
	_, err = s.Claim(ctx, "waiting", time.Minute)
	requireError(t, err, ErrEmpty)
	for _, job := range running[:2] {
		requireError(t, s.Complete(ctx, job.ID, job.Worker, job.Fence, nil), nil)
	}
	if got := claim(t, ctx, s, "fresh"); got.Tenant != "b" {
		t.Fatalf("oldest eligible tenant was skipped: %+v", got)
	}
}

func TestClaimSkipsLockedTenant(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "a", "first", 1)
	enqueue(t, ctx, s, "b", "second", 1)
	tx, err := s.pool.Begin(ctx)
	requireError(t, err, nil)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT tenant FROM tenants WHERE tenant='a' FOR UPDATE")
	requireError(t, err, nil)
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if job := claim(t, deadline, s, "w"); job.Tenant != "b" {
		t.Fatalf("expected unlocked tenant, got %s", job.Tenant)
	}
}

func TestConcurrentClaimsCannotOverbook(t *testing.T) {
	s, ctx := testStore(t)
	for i := range 12 {
		enqueue(t, ctx, s, "single", fmt.Sprint(i), 3)
	}
	for wave := range 6 {
		const workers = 24
		claimed := make([]Job, workers)
		errs := parallelCalls(workers, func(i int) error {
			var err error
			claimed[i], err = s.Claim(ctx, fmt.Sprintf("w%d", i), time.Minute)
			return err
		})
		leases := map[string]Job{}
		for i, err := range errs {
			if errors.Is(err, ErrEmpty) {
				continue
			}
			requireError(t, err, nil)
			job := claimed[i]
			if _, duplicate := leases[job.ID]; duplicate || job.Attempt != 1 {
				t.Fatalf("double claim: %+v", job)
			}
			leases[job.ID] = job
		}
		// SKIP LOCKED can produce transient empty polls while another
		// transaction holds the only tenant row. Fill any unused slot.
		for len(leases) < 2 {
			job := claim(t, ctx, s, "extra")
			if _, duplicate := leases[job.ID]; duplicate {
				t.Fatal("duplicate lease")
			}
			leases[job.ID] = job
		}
		counts, err := s.Counts(ctx)
		requireError(t, err, nil)
		if len(leases) != 2 || counts["running"] != 2 {
			t.Fatalf("wave %d overbooked: %v", wave, counts)
		}
		for _, job := range leases {
			requireError(t, s.Complete(ctx, job.ID, job.Worker, job.Fence, nil), nil)
		}
	}
	_, err := s.Claim(ctx, "last", time.Minute)
	requireError(t, err, ErrEmpty)
}

func TestClaimPassesLockedOverdueJob(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "a", "crashed", 2)
	a := claim(t, ctx, s, "old-a")
	enqueue(t, ctx, s, "b", "completed", 2)
	b := claim(t, ctx, s, "old-b")
	requireError(t, s.Complete(ctx, b.ID, b.Worker, b.Fence, nil), nil)
	ready := enqueue(t, ctx, s, "b", "ready", 2)
	expire(t, ctx, s, a)

	tx, err := s.pool.Begin(ctx)
	requireError(t, err, nil)
	defer tx.Rollback(ctx)
	_, err = tx.Exec(ctx, "SELECT id FROM jobs WHERE id=$1 FOR UPDATE", a.ID)
	requireError(t, err, nil)
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	job := claim(t, deadline, s, "fresh")
	if job.ID != ready.ID {
		t.Fatalf("locked overdue job stalled an unrelated tenant: %+v", job)
	}
	requireError(t, tx.Rollback(ctx), nil)
	recovered := claim(t, ctx, s, "next")
	if recovered.ID != a.ID || recovered.Fence != a.Fence+1 {
		t.Fatalf("lost deferred recovery: %+v", recovered)
	}
}

func TestEnqueueForeignKeyLockDoesNotStopDispatch(t *testing.T) {
	s, ctx := testStore(t)
	ready := enqueue(t, ctx, s, "a", "ready", 2)
	tx, err := s.pool.Begin(ctx)
	requireError(t, err, nil)
	defer tx.Rollback(ctx)
	// A writer inserting another job holds KEY SHARE on its parent until commit.
	_, err = tx.Exec(ctx, "SELECT tenant FROM tenants WHERE tenant='a' FOR KEY SHARE")
	requireError(t, err, nil)
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if job := claim(t, deadline, s, "worker"); job.ID != ready.ID {
		t.Fatalf("unrelated insert blocked dispatch: %+v", job)
	}
}

func TestSnapshotDistinguishesBackoffFromStalledWork(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "shop", "lease", 3)
	running := claim(t, ctx, s, "worker")
	delayed := enqueue(t, ctx, s, "shop", "retry", 3)
	_, err := s.pool.Exec(ctx, "UPDATE jobs SET available_at=now()+interval '1 hour' WHERE id=$1", delayed.ID)
	requireError(t, err, nil)
	m, err := s.Snapshot(ctx)
	requireError(t, err, nil)
	if m.States["queued"] != 1 || m.Due != 0 || m.OldestDueSeconds != 0 || m.Expired != 0 {
		t.Fatalf("backoff counted as a stall: %+v", m)
	}
	_, err = s.pool.Exec(ctx, "UPDATE jobs SET lease_until=now()-interval '1 second' WHERE id=$1", running.ID)
	requireError(t, err, nil)
	due := enqueue(t, ctx, s, "shop", "ready", 3)
	_, err = s.pool.Exec(ctx, "UPDATE jobs SET available_at=now()-interval '45 seconds' WHERE id=$1", due.ID)
	requireError(t, err, nil)
	m, err = s.Snapshot(ctx)
	requireError(t, err, nil)
	if m.Due != 1 || m.Expired != 1 || m.OldestDueSeconds < 45 || m.States["queued"] != 2 || m.States["running"] != 1 {
		t.Fatalf("incorrect queue pressure: %+v", m)
	}
}
