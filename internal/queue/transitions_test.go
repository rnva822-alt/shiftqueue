package queue

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

func assertStale(t *testing.T, ctx context.Context, s *Store, job Job) {
	t.Helper()
	requireError(t, s.Heartbeat(ctx, job.ID, job.Worker, job.Fence, time.Minute), ErrStale)
	requireError(t, s.Complete(ctx, job.ID, job.Worker, job.Fence, json.RawMessage(`{"stale":true}`)), ErrStale)
	requireError(t, s.Fail(ctx, job.ID, job.Worker, job.Fence, "stale"), ErrStale)
}

// Move a lease across the database clock without a timing-sensitive sleep.
func expire(t *testing.T, ctx context.Context, s *Store, job Job) {
	t.Helper()
	tag, err := s.pool.Exec(ctx, `
        UPDATE jobs SET lease_until=statement_timestamp()-interval '1 second'
        WHERE id=$1 AND state='running' AND fence=$2`, job.ID, job.Fence)
	requireError(t, err, nil)
	if tag.RowsAffected() != 1 {
		t.Fatal("expected exactly one live attempt")
	}
}

func TestHeartbeatAndRecoveryFenceSameWorker(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "acme", "crash", 3)
	old := claim(t, ctx, s, "worker-a")
	impostor := old
	impostor.Worker = "worker-b"
	assertStale(t, ctx, s, impostor)

	requireError(t, s.Heartbeat(ctx, old.ID, old.Worker, old.Fence, 2*time.Minute), nil)
	renewed := get(t, ctx, s, old.ID)
	if !renewed.LeaseUntil.After(*old.LeaseUntil) || renewed.Fence != old.Fence || renewed.Attempt != 1 {
		t.Fatalf("heartbeat changed ownership or failed to extend the lease: %+v", renewed)
	}
	_, err := s.Claim(ctx, "worker-b", time.Minute)
	requireError(t, err, ErrEmpty)

	expire(t, ctx, s, old)
	assertStale(t, ctx, s, old) // no subsequent claim has changed the fence yet
	recovered := claim(t, ctx, s, old.Worker)
	if recovered.ID != old.ID || recovered.Fence != old.Fence+1 || recovered.Attempt != 2 {
		t.Fatalf("expected a fresh attempt: %+v", recovered)
	}
	assertStale(t, ctx, s, old) // identical worker name, obsolete token
	requireError(t, s.Complete(ctx, old.ID, old.Worker, recovered.Fence, json.RawMessage(`{"ok":true}`)), nil)
	assertStale(t, ctx, s, recovered)
	job := get(t, ctx, s, old.ID)
	var result struct{ OK bool }
	requireError(t, json.Unmarshal(job.Result, &result), nil)
	if !result.OK || job.State != "succeeded" || job.LeaseUntil != nil || job.Worker != "" || job.LastError != "" {
		t.Fatalf("bad completion: %+v", job)
	}
	events := history(t, ctx, s, old.ID, "enqueued", "claimed", "expired", "claimed", "succeeded")
	if events[2].Fence != old.Fence || events[2].Worker != old.Worker || events[4].Fence != recovered.Fence {
		t.Fatalf("missing lease identity in journal: %+v", events)
	}
}

func TestFinalExpiryCommitsEvenWhenQueueEmpty(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "acme", "last-try", 1)
	leased, err := s.Claim(ctx, "crashed", 5*time.Millisecond)
	requireError(t, err, nil)
	// This case exercises a real clock crossing, independent of client time.
	_, err = s.pool.Exec(ctx, "SELECT pg_sleep(0.010)")
	requireError(t, err, nil)
	_, err = s.Claim(ctx, "new", time.Minute)
	requireError(t, err, ErrEmpty)
	dead := get(t, ctx, s, leased.ID)
	if dead.State != "dead" || dead.Attempt != 1 || dead.Fence != leased.Fence ||
		dead.LastError != "lease expired" || dead.Worker != "" || dead.LeaseUntil != nil {
		t.Fatalf("lost final expiry: %+v", dead)
	}
	history(t, ctx, s, leased.ID, "enqueued", "claimed", "expired", "dead")
	assertStale(t, ctx, s, leased)
}

func TestRecoverSeveralExpiredLeasesUnderContention(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "a", "exhausted", 1)
	enqueue(t, ctx, s, "a", "retry", 2)
	exhausted := claim(t, ctx, s, "old-1")
	retry := claim(t, ctx, s, "old-2")
	expire(t, ctx, s, exhausted)
	expire(t, ctx, s, retry)

	const n = 12
	jobs := make([]Job, n)
	errs := parallelCalls(n, func(i int) error {
		var err error
		jobs[i], err = s.Claim(ctx, "replacement", time.Minute)
		return err
	})
	wins := 0
	for i, err := range errs {
		if errors.Is(err, ErrEmpty) {
			continue
		}
		requireError(t, err, nil)
		wins++
		if jobs[i].ID != retry.ID || jobs[i].Attempt != 2 || jobs[i].Fence != 2 {
			t.Fatalf("wrong claim after expiry: %+v", jobs[i])
		}
	}
	if wins != 1 {
		t.Fatalf("%d workers acquired a retryable lease", wins)
	}
	history(t, ctx, s, exhausted.ID, "enqueued", "claimed", "expired", "dead")
	history(t, ctx, s, retry.ID, "enqueued", "claimed", "expired", "claimed")
	assertStale(t, ctx, s, retry)
}

func TestBackoffDeadLetterAndReplay(t *testing.T) {
	s, ctx := testStore(t)
	const attempts = 8
	input := enqueue(t, ctx, s, "shop", "poison", attempts)
	kinds := []string{"enqueued"}
	var last Job
	for attempt := 1; attempt <= attempts; attempt++ {
		last = claim(t, ctx, s, "worker")
		if last.ID != input.ID || last.Attempt != attempt || last.Fence != int64(attempt) {
			t.Fatalf("attempt %d: %+v", attempt, last)
		}
		requireError(t, s.Fail(ctx, last.ID, last.Worker, last.Fence, "upstream unavailable"), nil)
		kinds = append(kinds, "claimed", "failed")
		job := get(t, ctx, s, input.ID)
		if job.LastError != "upstream unavailable" || job.Worker != "" || job.LeaseUntil != nil {
			t.Fatalf("bad failure: %+v", job)
		}
		if attempt == attempts {
			if job.State != "dead" {
				t.Fatalf("expected a dead letter, got %s", job.State)
			}
			kinds = append(kinds, "dead")
			break
		}
		wait := job.AvailableAt.Sub(job.UpdatedAt)
		expected := time.Second << min(attempt-1, 5)
		if job.State != "queued" || wait != expected {
			t.Fatalf("attempt %d: got %s after %s, want queued after %s", attempt, job.State, wait, expected)
		}
		_, err := s.Claim(ctx, "early", time.Minute)
		requireError(t, err, ErrEmpty)
		// Fast-forward only the retry timestamp. The actual delay was
		// measured above from two timestamps generated by one statement.
		_, err = s.pool.Exec(ctx, "UPDATE jobs SET available_at=statement_timestamp() WHERE id=$1", input.ID)
		requireError(t, err, nil)
	}
	history(t, ctx, s, input.ID, kinds...)
	_, err := s.Claim(ctx, "over-budget", time.Minute)
	requireError(t, err, ErrEmpty)

	// Two operators press replay at once. One reset, one journal entry.
	errs := parallelCalls(2, func(_ int) error {
		_, err := s.Replay(ctx, input.ID)
		return err
	})
	if !((errs[0] == nil && errors.Is(errs[1], ErrConflict)) ||
		(errs[1] == nil && errors.Is(errs[0], ErrConflict))) {
		t.Fatalf("replay race: %v", errs)
	}
	reset := get(t, ctx, s, input.ID)
	if reset.Attempt != 0 || reset.State != "queued" || reset.Fence != last.Fence || reset.LastError != "" {
		t.Fatalf("bad replay: %+v", reset)
	}
	fresh := claim(t, ctx, s, last.Worker)
	if fresh.Fence != last.Fence+1 || fresh.Attempt != 1 {
		t.Fatalf("fence reused after replay: %+v", fresh)
	}
	assertStale(t, ctx, s, last)
	requireError(t, s.Complete(ctx, fresh.ID, fresh.Worker, fresh.Fence, nil), nil)
	history(t, ctx, s, input.ID, append(kinds, "replayed", "claimed", "succeeded")...)
}

func TestConcurrentCompleteAndFailOnlyOneWins(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "shop", "race", 1)
	job := claim(t, ctx, s, "worker")
	errs := parallelCalls(2, func(i int) error {
		if i == 0 {
			return s.Complete(ctx, job.ID, job.Worker, job.Fence, json.RawMessage(`true`))
		}
		return s.Fail(ctx, job.ID, job.Worker, job.Fence, "deadline")
	})
	if errs[0] == nil {
		requireError(t, errs[1], ErrStale)
		history(t, ctx, s, job.ID, "enqueued", "claimed", "succeeded")
	} else {
		requireError(t, errs[0], ErrStale)
		requireError(t, errs[1], nil)
		history(t, ctx, s, job.ID, "enqueued", "claimed", "failed", "dead")
	}
}

func TestJournalFailureRollsBackCompletion(t *testing.T) {
	s, ctx := testStore(t)
	enqueue(t, ctx, s, "acme", "atomic", 3)
	job := claim(t, ctx, s, "worker")
	_, err := s.pool.Exec(ctx, "ALTER TABLE job_events ADD CONSTRAINT inject_failure CHECK (kind <> 'succeeded')")
	requireError(t, err, nil)
	err = s.Complete(ctx, job.ID, job.Worker, job.Fence, json.RawMessage(`42`))
	if err == nil {
		t.Fatal("expected journal insertion failure")
	}
	current := get(t, ctx, s, job.ID)
	if current.State != "running" || current.Worker != job.Worker || current.Result != nil {
		t.Fatalf("completion escaped transaction rollback: %+v", current)
	}
	history(t, ctx, s, job.ID, "enqueued", "claimed")
	_, err = s.pool.Exec(ctx, "ALTER TABLE job_events DROP CONSTRAINT inject_failure")
	requireError(t, err, nil)
	requireError(t, s.Complete(ctx, job.ID, job.Worker, job.Fence, json.RawMessage(`42`)), nil)
}
