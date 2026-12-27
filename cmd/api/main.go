// Command api runs the ShiftQueue dashboard, HTTP API and operational probes.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rnva822-alt/shiftqueue/internal/dashboard"
	"github.com/rnva822-alt/shiftqueue/internal/queue"
	"github.com/rnva822-alt/shiftqueue/internal/server"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		slog.Error("API stopped", "reason", err)
		os.Exit(1)
	}
}

func run(ctx context.Context) error {
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		return errors.New("DATABASE_URL is required")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		// pgx parse errors can quote a user-supplied DSN, including its password.
		return errors.New("invalid DATABASE_URL")
	}
	cfg.ConnConfig.RuntimeParams["application_name"] = "shiftqueue-api"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return errors.New("database pool initialization failed")
	}
	defer pool.Close()

	store := queue.New(pool)
	startup, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = store.Migrate(startup)
	cancel()
	if err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return errors.New("database migration failed, check connectivity and schema permissions")
	}

	addr := os.Getenv("LISTEN_ADDR")
	if addr == "" {
		addr = "127.0.0.1:8090"
	}
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return errors.New("cannot bind LISTEN_ADDR")
	}
	slog.Info("API listening", "address", listener.Addr().String())
	return serve(ctx, listener, server.New(store, dashboard.Files()))
}

func serve(ctx context.Context, listener net.Listener, handler http.Handler) error {
	srv := &http.Server{
		Handler:           handler,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return errors.New("HTTP listener failed")
	case <-ctx.Done():
		slog.Info("API draining requests")
		// Signal cancellation stops new connections. Existing handlers keep
		// their request contexts until they finish or the drain budget expires.
		drain, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		if err := srv.Shutdown(drain); err != nil {
			_ = srv.Close()
			return errors.New("API shutdown timed out")
		}
		<-done
		return nil
	}
}
