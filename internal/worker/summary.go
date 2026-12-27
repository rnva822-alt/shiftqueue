package worker

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"
	"unicode/utf8"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

type batch struct {
	Label     string `json:"label"`
	Duration  *int   `json:"duration_ms"`
	FailUntil int    `json:"fail_until"`
	Samples   []int  `json:"measurements_ms"`
}

type statistics struct {
	Count int `json:"count"`
	Min   int `json:"min_ms"`
	P95   int `json:"p95_ms"`
	Max   int `json:"max_ms"`
}

type receipt struct {
	Label   string      `json:"label"`
	Attempt int         `json:"attempt"`
	Summary *statistics `json:"summary,omitempty"`
}

// Summarize computes a nearest-rank latency percentile. The two timing
// controls let operators reproduce slow work and transient failures locally.
func Summarize(ctx context.Context, job queue.Job) (json.RawMessage, error) {
	var input batch
	if err := json.Unmarshal(job.Payload, &input); err != nil {
		return nil, errors.New("invalid summary payload types")
	}
	ms := 1200
	if input.Duration != nil {
		ms = *input.Duration
	}
	if ms < 0 || ms > 30000 || input.FailUntil < 0 || input.FailUntil > 10 || utf8.RuneCountInString(input.Label) > 160 {
		return nil, errors.New("expected duration_ms 0..30000, fail_until 0..10 and label of at most 160 characters")
	}
	for _, n := range input.Samples {
		if n < 0 || n > 86400000 {
			return nil, errors.New("measurements_ms must contain integer durations from 0 to 86400000")
		}
	}
	if input.Label == "" {
		input.Label = job.Key
	}
	timer := time.NewTimer(time.Duration(ms) * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
	}
	if job.Attempt <= input.FailUntil {
		return nil, errors.New("simulated transient failure")
	}
	out := receipt{Label: input.Label, Attempt: job.Attempt}
	if n := len(input.Samples); n > 0 {
		slices.Sort(input.Samples)
		out.Summary = &statistics{Count: n, Min: input.Samples[0], Max: input.Samples[n-1], P95: input.Samples[(95*n+99)/100-1]}
	}
	return json.Marshal(out)
}
