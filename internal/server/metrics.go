package server

import (
	"context"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"
)

var jobStates = [...]string{"queued", "running", "succeeded", "dead"}

// Keep label cardinality independent of the number of tenants, jobs and keys.
type counters struct {
	created, duplicates, conflicts, replays atomic.Uint64
}

func (s *server) scrape(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	m, err := s.store.Snapshot(ctx)
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	fmt.Fprintln(w, "# HELP shiftqueue_database_up Whether the API could read job counts.")
	fmt.Fprintln(w, "# TYPE shiftqueue_database_up gauge")
	if err != nil {
		// A failed scrape must never look like an empty queue.
		fmt.Fprintln(w, "shiftqueue_database_up 0")
	} else {
		fmt.Fprintln(w, "shiftqueue_database_up 1")
		fmt.Fprintln(w, "# HELP shiftqueue_jobs Current database job counts by state.")
		fmt.Fprintln(w, "# TYPE shiftqueue_jobs gauge")
		for _, state := range jobStates {
			fmt.Fprintf(w, "shiftqueue_jobs{state=%q} %d\n", state, m.States[state])
		}
		fmt.Fprintln(w, "# HELP shiftqueue_due_jobs Queued jobs past their scheduled time, including those waiting for a tenant slot.")
		fmt.Fprintln(w, "# TYPE shiftqueue_due_jobs gauge")
		fmt.Fprintf(w, "shiftqueue_due_jobs %d\n", m.Due)
		fmt.Fprintln(w, "# HELP shiftqueue_oldest_due_seconds Seconds since the earliest due queued job became available, or zero when none are due.")
		fmt.Fprintln(w, "# TYPE shiftqueue_oldest_due_seconds gauge")
		fmt.Fprintf(w, "shiftqueue_oldest_due_seconds %g\n", m.OldestDueSeconds)
		fmt.Fprintln(w, "# HELP shiftqueue_expired_leases Running jobs whose ownership has expired but which have not yet been recovered.")
		fmt.Fprintln(w, "# TYPE shiftqueue_expired_leases gauge")
		fmt.Fprintf(w, "shiftqueue_expired_leases %d\n", m.Expired)
	}
	fmt.Fprintln(w, "# HELP shiftqueue_enqueue_total Enqueue outcomes observed by this API process.")
	fmt.Fprintln(w, "# TYPE shiftqueue_enqueue_total counter")
	fmt.Fprintf(w, "shiftqueue_enqueue_total{outcome=\"created\"} %d\n", s.metrics.created.Load())
	fmt.Fprintf(w, "shiftqueue_enqueue_total{outcome=\"duplicate\"} %d\n", s.metrics.duplicates.Load())
	fmt.Fprintf(w, "shiftqueue_enqueue_total{outcome=\"conflict\"} %d\n", s.metrics.conflicts.Load())
	fmt.Fprintln(w, "# HELP shiftqueue_replays_total Successful dead-letter replays by this API process.")
	fmt.Fprintln(w, "# TYPE shiftqueue_replays_total counter")
	fmt.Fprintf(w, "shiftqueue_replays_total %d\n", s.metrics.replays.Load())
}
