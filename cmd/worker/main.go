package main

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"os"
	"os/signal"
	"regexp"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/rnva822-alt/shiftqueue/internal/queue"
	"github.com/rnva822-alt/shiftqueue/internal/worker"
)

const lease = 6 * time.Second

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("worker stopped", "reason", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	name := os.Getenv("WORKER_ID")
	if name == "" {
		name, _ = os.Hostname()
	}
	if !regexp.MustCompile(`^[A-Za-z0-9_-]{1,64}$`).MatchString(name) {
		return errors.New("set WORKER_ID to 1..64 letters, numbers, hyphens or underscores")
	}
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return errors.New("invalid DATABASE_URL")
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "shiftqueue-" + name
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return errors.New("database pool failed to initialize")
	}
	defer pool.Close()
	store := queue.New(pool)
	start, stop := context.WithTimeout(ctx, 30*time.Second)
	err = store.Migrate(start)
	stop()
	if err != nil {
		return errors.New("database migration failed")
	}
	log := slog.With("worker", name)
	log.Info("listening for work")
	for ctx.Err() == nil {
		poll, cancel := context.WithTimeout(ctx, 3*time.Second)
		job, err := store.Claim(poll, name, lease)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			delay := time.Duration(150+rand.IntN(150)) * time.Millisecond
			if !errors.Is(err, queue.ErrEmpty) {
				log.Warn("claim unavailable, retrying")
				delay += time.Second
			}
			select {
			case <-ctx.Done():
				return nil
			case <-time.After(delay):
			}
			continue
		}
		joblog := log.With("job", job.ID, "fence", job.Fence, "attempt", job.Attempt)
		joblog.Info("claimed")
		// Drain the current job after SIGTERM. If the process is killed, other
		// workers can recover it once its last lease expires.
		task, finish := context.WithTimeout(context.WithoutCancel(ctx), 35*time.Second)
		err = worker.Process(task, store, job, lease, worker.Summarize)
		finish()
		switch {
		case errors.Is(err, queue.ErrStale):
			joblog.Warn("ownership lost, result discarded")
		case err != nil:
			joblog.Warn("outcome uncertain, leaving recovery to the queue")
		default:
			joblog.Info("outcome committed")
		}
	}
	return nil
}
