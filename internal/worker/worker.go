// Package worker keeps a claim alive while a cancellable handler runs.
package worker

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

type LeaseStore interface {
	Heartbeat(context.Context, string, string, int64, time.Duration) error
	Complete(context.Context, string, string, int64, json.RawMessage) error
	Fail(context.Context, string, string, int64, string) error
}

// Handler implementations must stop on cancellation. Error messages are
// persisted in the event history, so they should contain no private data.
type Handler func(context.Context, queue.Job) (json.RawMessage, error)

type outcome struct {
	value json.RawMessage
	err   error
}

// Process serializes renewals and finalization. An uncertain renewal stops
// the handler without trying to mutate the job again. PostgreSQL is the
// authority on whether this lease can still commit.
func Process(ctx context.Context, store LeaseStore, job queue.Job, ttl time.Duration, handle Handler) error {
	if ttl < 3*time.Millisecond {
		return errors.New("lease is too short")
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tick := time.NewTicker(ttl / 3)
	defer tick.Stop()
	result := make(chan outcome, 1)
	go func() {
		value, err := handle(ctx, job)
		result <- outcome{value, err}
	}()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
			call, stop := context.WithTimeout(ctx, ttl/3)
			err := store.Heartbeat(call, job.ID, job.Worker, job.Fence, ttl)
			stop()
			if err != nil {
				return err
			}
		case r := <-result:
			if ctx.Err() != nil {
				return ctx.Err()
			}
			call, stop := context.WithTimeout(ctx, ttl/3)
			defer stop()
			if r.err != nil {
				return store.Fail(call, job.ID, job.Worker, job.Fence, r.err.Error())
			}
			return store.Complete(call, job.ID, job.Worker, job.Fence, r.value)
		}
	}
}
