package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/fstest"
	"time"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

const (
	sampleID = "72d1f0ee-5fd1-4d41-b03b-a3ada7dce2d8"
	path     = "/api/jobs/" + sampleID
	sample   = `{"tenant":"north","key":"invoice-42","payload":{"label":"Invoice 42"}}`
)

type fakeStore struct {
	input       queue.Input
	queryTenant string
	queryLimit  int
	jobs        []queue.Job
	counts      map[string]int64
	dbError     error
	duplicate   bool
}

func (s *fakeStore) Enqueue(ctx context.Context, in queue.Input) (queue.Job, bool, error) {
	s.input = in
	return queue.Job{ID: sampleID, Tenant: in.Tenant, Key: in.Key, Payload: in.Payload, MaxAttempts: in.MaxAttempts}, s.duplicate, s.dbError
}

func (s *fakeStore) Get(ctx context.Context, id string) (queue.Job, error) {
	return queue.Job{ID: id}, s.dbError
}

func (s *fakeStore) List(ctx context.Context, tenant string, limit int) ([]queue.Job, error) {
	s.queryTenant, s.queryLimit = tenant, limit
	return s.jobs, s.dbError
}

func (s *fakeStore) Events(ctx context.Context, id string) ([]queue.Event, error) {
	return nil, s.dbError
}

func (s *fakeStore) Replay(ctx context.Context, id string) (queue.Job, error) {
	return queue.Job{ID: id, State: "queued"}, s.dbError
}

func (s *fakeStore) Counts(ctx context.Context) (map[string]int64, error) {
	return s.counts, s.dbError
}

func (s *fakeStore) Snapshot(ctx context.Context) (queue.Snapshot, error) {
	return queue.Snapshot{States: s.counts, Due: 3, Expired: 1, OldestDueSeconds: 4.25}, s.dbError
}

func (s *fakeStore) Ready(ctx context.Context) error {
	return s.dbError
}

func request(t *testing.T, h http.Handler, method, url, body string, want int) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, url, strings.NewReader(body))
	if body != "" {
		req.Header.Set("Content-Type", "application/json; charset=utf-8")
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != want {
		t.Fatalf("%s %s: got %d, want %d: %s", method, url, w.Code, want, w.Body)
	}
	if want >= 400 {
		var problem map[string]string
		if json.Unmarshal(w.Body.Bytes(), &problem) != nil || len(problem) != 1 || problem["error"] == "" {
			t.Fatalf("invalid error envelope: %s", w.Body)
		}
	}
	return w
}

func TestInputBoundaries(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(store, nil)
	w := request(t, h, "POST", "/api/jobs", sample, 201)
	if store.input.MaxAttempts != 3 || store.input.Key != "invoice-42" || w.Header().Get("Location") != path {
		t.Fatalf("unexpected default job: %+v, location %q", store.input, w.Header().Get("Location"))
	}
	prefix := `{"tenant":"north","key":"order","payload":`
	bigPayload := `{"x":"` + strings.Repeat("a", maxPayload-8) + `"}`
	request(t, h, "POST", "/api/jobs", prefix+bigPayload+`,"max_attempts":10}`, 201)
	if len(store.input.Payload) != maxPayload || store.input.MaxAttempts != 10 {
		t.Fatal("boundary input changed")
	}
	tests := []struct {
		label, body string
		status      int
	}{
		{"empty", "", 400},
		{"array", "[]", 400},
		{"second object", sample + sample, 400},
		{"bad UTF8", prefix + "{\"label\":\"\xff\"}}", 400},
		{"unknown field", prefix + `{},"state":"running"}`, 400},
		{"invalid tenant", strings.Replace(sample, "north", "bad space", 1), 400},
		{"long tenant", strings.Replace(sample, "north", strings.Repeat("a", 65), 1), 400},
		{"empty key", strings.Replace(sample, "invoice-42", "", 1), 400},
		{"long key", strings.Replace(sample, "invoice-42", strings.Repeat("b", 129), 1), 400},
		{"missing payload", `{"tenant":"north","key":"key"}`, 400},
		{"null payload", prefix + "null}", 400},
		{"wrong payload type", prefix + "[]}", 400},
		{"explicit zero", prefix + `{},"max_attempts":0}`, 400},
		{"null budget", prefix + `{},"max_attempts":null}`, 400},
		{"high budget", prefix + `{},"max_attempts":11}`, 400},
		{"oversize payload", prefix + strings.Replace(bigPayload, "a", "aa", 1) + "}", 413},
		{"oversize body", sample + strings.Repeat(" ", maxBody), 413},
	}
	for _, tc := range tests {
		t.Run(tc.label, func(t *testing.T) {
			// Validation should reject these requests before touching the database.
			request(t, newHandler(nil, nil), "POST", "/api/jobs", tc.body, tc.status)
		})
	}
	req := httptest.NewRequest("POST", "/api/jobs", strings.NewReader(sample))
	req.Header.Set("Content-Type", "text/plain")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 415 {
		t.Fatalf("non-JSON input returned %d", w.Code)
	}
}

func TestListEventsAndCounts(t *testing.T) {
	store := &fakeStore{counts: map[string]int64{"queued": 2}}
	h := newHandler(store, nil)
	w := request(t, h, "GET", "/api/jobs", "", 200)
	if store.queryLimit != 100 || w.Body.String() != `{"jobs":[]}` {
		t.Fatalf("default list: %s", w.Body)
	}
	request(t, h, "GET", "/api/jobs?tenant=demo_1&limit=200", "", 200)
	if store.queryTenant != "demo_1" || store.queryLimit != 200 {
		t.Fatal("incorrect list arguments")
	}
	for _, q := range []string{"limit=0", "limit=201", "limit=bad", "limit=1&limit=2", "tenant=bad%20tenant", "tenant=a&tenant=b"} {
		request(t, h, "GET", "/api/jobs?"+q, "", 400)
	}
	w = request(t, h, "GET", path+"/events", "", 200)
	if w.Body.String() != `{"events":[]}` {
		t.Fatalf("empty events: %s", w.Body)
	}
	w = request(t, h, "GET", "/api/counts", "", 200)
	if w.Body.String() != `{"dead":0,"queued":2,"running":0,"succeeded":0}` {
		t.Fatalf("counts: %s", w.Body)
	}
}

func TestPrivateFailuresAndRouting(t *testing.T) {
	store := &fakeStore{}
	h := newHandler(store, nil)
	const private = "do-not-expose-dsn-or-payload"
	for _, tc := range []struct {
		err    error
		status int
	}{
		{queue.ErrInvalid, 400}, {queue.ErrNotFound, 404}, {queue.ErrConflict, 409},
		{context.DeadlineExceeded, 503}, {errors.New("database failed"), 503},
	} {
		store.dbError = fmt.Errorf("%s: %w", private, tc.err)
		w := request(t, h, "POST", path+"/replay", "", tc.status)
		if strings.Contains(w.Body.String(), private) {
			t.Fatal("private error returned to a client")
		}
	}
	store.dbError = nil
	request(t, h, "POST", path+"/replay", "{}", 200)
	request(t, h, "POST", path+"/replay", `{"attempt":0}`, 400)
	request(t, h, "POST", path+"/replay", strings.Repeat(" ", maxBody+1), 413)
	request(t, h, "GET", "/api/jobs/not-an-id", "", 400)
	for _, suffix := range []string{"claim", "heartbeat", "fail", "complete"} {
		request(t, h, "POST", path+"/"+suffix, "", 404)
	}
	w := request(t, h, "DELETE", "/api/jobs", "", 405)
	if w.Header().Get("Allow") != "GET, HEAD, POST" {
		t.Fatal("missing Allow header")
	}
	request(t, h, "GET", path+"/replay", "", 405)
}

func TestProbesAndMetrics(t *testing.T) {
	store := &fakeStore{counts: map[string]int64{"succeeded": 7}}
	h := newHandler(store, nil)
	request(t, h, "POST", "/api/jobs", sample, 201)
	store.duplicate = true
	request(t, h, "POST", "/api/jobs", sample, 200)
	store.dbError = queue.ErrConflict
	request(t, h, "POST", "/api/jobs", sample, 409)
	store.dbError = nil
	request(t, h, "POST", path+"/replay", "", 200)
	request(t, h, "GET", "/readyz", "", 200)
	w := request(t, h, "GET", "/metrics", "", 200)
	if !strings.HasPrefix(w.Header().Get("Content-Type"), "text/plain; version=0.0.4") {
		t.Fatal("wrong scrape format")
	}
	for _, metric := range []string{
		"shiftqueue_database_up 1",
		"shiftqueue_due_jobs 3", "shiftqueue_expired_leases 1", "shiftqueue_oldest_due_seconds 4.25",
		`shiftqueue_jobs{state="succeeded"} 7`,
		`shiftqueue_jobs{state="dead"} 0`,
		`shiftqueue_enqueue_total{outcome="created"} 1`,
		`shiftqueue_enqueue_total{outcome="duplicate"} 1`,
		`shiftqueue_enqueue_total{outcome="conflict"} 1`,
		"shiftqueue_replays_total 1",
	} {
		if !strings.Contains(w.Body.String(), "\n"+metric+"\n") {
			t.Errorf("missing metric %s", metric)
		}
	}
	store.dbError = errors.New("unavailable")
	request(t, h, "GET", "/healthz", "", 200)
	request(t, h, "GET", "/readyz", "", 503)
	w = request(t, h, "GET", "/metrics", "", 200)
	if !strings.Contains(w.Body.String(), "shiftqueue_database_up 0") || strings.Contains(w.Body.String(), "shiftqueue_jobs{") ||
		strings.Contains(w.Body.String(), "shiftqueue_due_jobs") || strings.Contains(w.Body.String(), "shiftqueue_oldest_due_seconds") || strings.Contains(w.Body.String(), "shiftqueue_expired_leases") {
		t.Fatal("database outage must not appear as a drained queue")
	}
}

func TestUIAndOpenAPI(t *testing.T) {
	h := newHandler(nil, fstest.MapFS{"index.html": {Data: []byte("home")}, "main.js": {Data: []byte("script")}})
	if request(t, h, "GET", "/", "", 200).Body.String() != "home" {
		t.Fatal("missing UI entry point")
	}
	if request(t, h, "GET", "/main.js", "", 200).Body.String() != "script" {
		t.Fatal("missing static asset")
	}
	spec := request(t, h, "GET", "/openapi.json", "", 200)
	var doc struct {
		Paths map[string]map[string]json.RawMessage `json:"paths"`
	}
	if err := json.Unmarshal(spec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for _, op := range []string{"get /api/jobs", "post /api/jobs", "get /api/jobs/{id}", "get /api/jobs/{id}/events", "post /api/jobs/{id}/replay", "get /api/counts", "get /metrics", "get /readyz", "get /healthz"} {
		method, path, _ := strings.Cut(op, " ")
		if doc.Paths[path][method] == nil {
			t.Errorf("missing operation %s", op)
		}
	}
}

type deadlineStore struct {
	jobStore
	deadline   time.Time
	aggregated bool
}

func (s *deadlineStore) Ready(ctx context.Context) error {
	s.deadline, _ = ctx.Deadline()
	return nil
}

func (s *deadlineStore) Snapshot(ctx context.Context) (queue.Snapshot, error) {
	s.aggregated = true
	s.deadline, _ = ctx.Deadline()
	return queue.Snapshot{}, nil
}
func TestProbeDeadline(t *testing.T) {
	store := &deadlineStore{}
	h := newHandler(store, nil)
	for _, endpoint := range []string{"/readyz", "/metrics"} {
		store.deadline = time.Time{}
		store.aggregated = false
		request(t, h, "GET", endpoint, "", 200)
		if store.aggregated != (endpoint == "/metrics") {
			t.Fatalf("unexpected count query behavior at %s", endpoint)
		}
		if store.deadline.IsZero() || time.Until(store.deadline) > 2*time.Second {
			t.Fatalf("unbounded SQL probe at %s", endpoint)
		}
	}
}
