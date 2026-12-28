// Package server exposes the queue's client API. Lease operations belong to workers.
package server

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"io/fs"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

//go:embed openapi.json
var specification []byte

// Restrict the HTTP layer to the operations a client is allowed to perform.
type jobStore interface {
	Enqueue(context.Context, queue.Input) (queue.Job, bool, error)
	Get(context.Context, string) (queue.Job, error)
	List(context.Context, string, int) ([]queue.Job, error)
	Events(context.Context, string) ([]queue.Event, error)
	Replay(context.Context, string) (queue.Job, error)
	Ready(context.Context) error
	Counts(context.Context) (map[string]int64, error)
	Snapshot(context.Context) (queue.Snapshot, error)
}

type server struct {
	store   jobStore
	metrics counters
}

// New serves the dashboard and API from the same origin.
func New(store *queue.Store, ui fs.FS) http.Handler {
	return newHandler(store, ui)
}

func newHandler(store jobStore, ui fs.FS) http.Handler {
	s := &server{store: store}
	mux := http.NewServeMux()
	// The fallback keeps method and route errors in the same JSON format as
	// validation failures. A method-specific ServeMux fallback would emit text.
	add := func(path string, get, post http.HandlerFunc) {
		allow := "GET, HEAD"
		if get == nil {
			allow = "POST"
		} else if post != nil {
			allow += ", POST"
		}
		mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Cache-Control", "no-store")
			ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
			defer cancel()
			r = r.WithContext(ctx)
			switch {
			case get != nil && (r.Method == http.MethodGet || r.Method == http.MethodHead):
				get(w, r)
			case post != nil && r.Method == http.MethodPost:
				post(w, r)
			default:
				w.Header().Set("Allow", allow)
				problem(w, http.StatusMethodNotAllowed, "method not allowed")
			}
		})
	}
	add("/api/jobs", s.list, s.enqueue)
	add("/api/jobs/{id}", s.get, nil)
	add("/api/jobs/{id}/events", s.events, nil)
	add("/api/jobs/{id}/replay", nil, s.replay)
	add("/api/counts", s.counts, nil)
	add("/healthz", func(w http.ResponseWriter, r *http.Request) {
		respond(w, http.StatusOK, map[string]string{"status": "ok"})
	}, nil)
	add("/readyz", s.ready, nil)
	add("/metrics", s.scrape, nil)
	add("/openapi.json", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(specification)
	}, nil)
	unknown := func(w http.ResponseWriter, r *http.Request) {
		problem(w, http.StatusNotFound, "route not found")
	}
	mux.HandleFunc("/api", unknown)
	mux.HandleFunc("/api/", unknown)
	if ui != nil {
		add("/", http.FileServerFS(ui).ServeHTTP, nil)
	}
	return mux
}

func (s *server) enqueue(w http.ResponseWriter, r *http.Request) {
	in, ok := readInput(w, r)
	if !ok {
		return
	}
	job, duplicate, err := s.store.Enqueue(r.Context(), in)
	switch {
	case err != nil:
		if errors.Is(err, queue.ErrConflict) {
			s.metrics.conflicts.Add(1)
		}
		storeError(w, err, "enqueue")
	case duplicate:
		s.metrics.duplicates.Add(1)
		respond(w, http.StatusOK, job)
	default:
		s.metrics.created.Add(1)
		w.Header().Set("Location", "/api/jobs/"+job.ID)
		respond(w, http.StatusCreated, job)
	}
}

func (s *server) list(w http.ResponseWriter, r *http.Request) {
	query, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil || len(query["tenant"]) > 1 || len(query["limit"]) > 1 {
		problem(w, http.StatusBadRequest, "invalid query parameters")
		return
	}
	tenant := query.Get("tenant")
	if tenant != "" && !validToken(tenant, 64) {
		problem(w, http.StatusBadRequest, "invalid tenant")
		return
	}
	limit := 100
	if query.Has("limit") {
		limit, err = strconv.Atoi(query.Get("limit"))
		if err != nil || limit < 1 || limit > 200 {
			problem(w, http.StatusBadRequest, "limit must be between 1 and 200")
			return
		}
	}
	jobs, err := s.store.List(r.Context(), tenant, limit)
	if err != nil {
		storeError(w, err, "list")
		return
	}
	if jobs == nil {
		jobs = []queue.Job{}
	}
	respond(w, http.StatusOK, map[string][]queue.Job{"jobs": jobs})
}

var uuid = regexp.MustCompile("^[[:xdigit:]]{8}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{4}-[[:xdigit:]]{12}$")

func validID(w http.ResponseWriter, r *http.Request) bool {
	if uuid.MatchString(r.PathValue("id")) {
		return true
	}
	problem(w, http.StatusBadRequest, "id must be a UUID")
	return false
}

func (s *server) get(w http.ResponseWriter, r *http.Request) {
	if !validID(w, r) {
		return
	}
	job, err := s.store.Get(r.Context(), r.PathValue("id"))
	if err != nil {
		storeError(w, err, "get")
		return
	}
	respond(w, http.StatusOK, job)
}

func (s *server) events(w http.ResponseWriter, r *http.Request) {
	if !validID(w, r) {
		return
	}
	events, err := s.store.Events(r.Context(), r.PathValue("id"))
	if err != nil {
		storeError(w, err, "events")
		return
	}
	if events == nil {
		events = []queue.Event{}
	}
	respond(w, http.StatusOK, map[string][]queue.Event{"events": events})
}

func (s *server) replay(w http.ResponseWriter, r *http.Request) {
	if !validID(w, r) {
		return
	}
	body, ok := readBody(w, r)
	if !ok {
		return
	}
	if len(body) > 0 {
		var obj map[string]json.RawMessage
		if json.Unmarshal(body, &obj) != nil || obj == nil || len(obj) != 0 {
			problem(w, http.StatusBadRequest, "replay accepts an empty body or {}")
			return
		}
	}
	job, err := s.store.Replay(r.Context(), r.PathValue("id"))
	if err != nil {
		storeError(w, err, "replay")
		return
	}
	s.metrics.replays.Add(1)
	respond(w, http.StatusOK, job)
}

func (s *server) counts(w http.ResponseWriter, r *http.Request) {
	counts, err := s.store.Counts(r.Context())
	if err != nil {
		storeError(w, err, "counts")
		return
	}
	states := make(map[string]int64, len(jobStates))
	for _, state := range jobStates {
		states[state] = counts[state]
	}
	respond(w, http.StatusOK, states)
}

func (s *server) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ready(ctx); err != nil {
		problem(w, http.StatusServiceUnavailable, "database unavailable")
		return
	}
	respond(w, http.StatusOK, map[string]string{"status": "ready"})
}

func storeError(w http.ResponseWriter, err error, operation string) {
	switch {
	case errors.Is(err, queue.ErrInvalid):
		problem(w, http.StatusBadRequest, "invalid request")
	case errors.Is(err, queue.ErrNotFound):
		problem(w, http.StatusNotFound, "job not found")
	case errors.Is(err, queue.ErrConflict), errors.Is(err, queue.ErrStale):
		if operation == "enqueue" {
			problem(w, http.StatusConflict, "key already used with different input")
		} else {
			problem(w, http.StatusConflict, "only dead jobs can be replayed")
		}
	default:
		// Database errors can contain connection strings and customer payloads.
		slog.Error("queue operation failed", "operation", operation, "timeout", errors.Is(err, context.DeadlineExceeded))
		problem(w, http.StatusServiceUnavailable, "queue unavailable")
	}
}

func problem(w http.ResponseWriter, status int, message string) {
	respond(w, status, map[string]string{"error": message})
}

func respond(w http.ResponseWriter, status int, data any) {
	body, err := json.Marshal(data)
	if err != nil {
		slog.Error("failed to encode API response")
		status = http.StatusInternalServerError
		body = []byte("{\"error\":\"response encoding failed\"}")
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(body)
}
