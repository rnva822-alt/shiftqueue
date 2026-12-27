package worker

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

type fakeLease struct {
	beat              chan struct{}
	lost              bool
	completed, failed int
	finalFence        int64
}

func (l *fakeLease) Heartbeat(_ context.Context, _ string, _ string, _ int64, _ time.Duration) error {
	if l.lost {
		return queue.ErrStale
	}
	select {
	case l.beat <- struct{}{}:
	default:
	}
	return nil
}
func (l *fakeLease) Complete(_ context.Context, _ string, _ string, f int64, _ json.RawMessage) error {
	l.completed++
	l.finalFence = f
	return nil
}
func (l *fakeLease) Fail(_ context.Context, _ string, _ string, f int64, _ string) error {
	l.failed++
	l.finalFence = f
	return nil
}

func TestRenewBeforeFinishing(t *testing.T) {
	for _, fail := range []bool{false, true} {
		lease := &fakeLease{beat: make(chan struct{}, 1)}
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		err := Process(ctx, lease, queue.Job{Fence: 12}, 30*time.Millisecond, func(ctx context.Context, _ queue.Job) (json.RawMessage, error) {
			select {
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-lease.beat:
			}
			if fail {
				return nil, errors.New("expected")
			}
			return json.RawMessage(`{}`), nil
		})
		cancel()
		if err != nil || lease.finalFence != 12 || lease.failed+lease.completed != 1 || (lease.failed == 1) != fail {
			t.Fatalf("wrong transition %+v: %v", lease, err)
		}
	}
}
func TestLostLeaseCancelsHandler(t *testing.T) {
	lease := &fakeLease{lost: true}
	stopped := make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	err := Process(ctx, lease, queue.Job{Fence: 9}, 30*time.Millisecond, func(ctx context.Context, _ queue.Job) (json.RawMessage, error) {
		<-ctx.Done()
		close(stopped)
		return nil, ctx.Err()
	})
	if !errors.Is(err, queue.ErrStale) || lease.failed+lease.completed != 0 {
		t.Fatalf("unexpected lease outcome %v", err)
	}
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("handler still running")
	}
}
func TestSummary(t *testing.T) {
	payload := json.RawMessage(`{"duration_ms":0,"fail_until":1,"measurements_ms":[300,2,4,8,9,10,7,6,5,4,3,2,8,4,3,10,9,10,4,3]}`)
	job := queue.Job{Attempt: 1, Key: "batch", Payload: payload}
	if _, err := Summarize(t.Context(), job); err == nil {
		t.Fatal("expected first attempt to fail")
	}
	job.Attempt = 2
	out, err := Summarize(t.Context(), job)
	var r receipt
	if err != nil || json.Unmarshal(out, &r) != nil || r.Summary == nil || *r.Summary != (statistics{Count: 20, Min: 2, Max: 300, P95: 10}) || r.Label != "batch" {
		t.Fatalf("summary %s / %v", out, err)
	}
}
func TestInvalidPayload(t *testing.T) {
	for _, p := range []string{`{"duration_ms":-1}`, `{"measurements_ms":[-1]}`, `{"fail_until":"yes"}`, `{"duration_ms":30001}`} {
		if _, err := Summarize(t.Context(), queue.Job{Payload: json.RawMessage(p)}); err == nil {
			t.Fatalf("accepted %s", p)
		}
	}
}
