package server

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/rnva822-alt/shiftqueue/internal/queue"
)

// Use a private search path on every connection, including connections opened
// later by the pool under concurrent requests.
func isolatedStore(t *testing.T) *queue.Store {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to run PostgreSQL integration tests")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal("invalid TEST_DATABASE_URL")
	}
	admin, err := pgxpool.NewWithConfig(ctx, cfg.Copy())
	if err != nil {
		t.Fatal("opening integration database")
	}
	t.Cleanup(admin.Close)
	var nonce [10]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		t.Fatal(err)
	}
	schema := fmt.Sprintf("shiftqueue_api_%x", nonce)
	if _, err := admin.Exec(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal("cannot create test schema")
	}
	t.Cleanup(func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := admin.Exec(cleanup, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("failed to remove schema %s", schema)
		}
	})
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal("opening schema pool")
	}
	t.Cleanup(pool.Close)
	store := queue.New(pool)
	// A working connection alone does not make the queue ready. Empty tables do.
	handler := New(store, nil)
	request(t, handler, "GET", "/readyz", "", 503)
	if err := store.Migrate(ctx); err != nil {
		t.Fatalf("migrate test schema: %v", err)
	}
	request(t, handler, "GET", "/readyz", "", 200)
	return store
}

func TestJobLifecyclePostgres(t *testing.T) {
	store := isolatedStore(t)
	api := httptest.NewServer(New(store, nil))
	defer api.Close()
	client := api.Client()
	client.Timeout = 10 * time.Second
	ctx := t.Context()
	call := func(method, endpoint, body string, status int, result any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, api.URL+endpoint, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		if body != "" {
			req.Header.Set("Content-Type", "application/json")
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		raw, err := io.ReadAll(res.Body)
		if err != nil {
			t.Fatal(err)
		}
		if res.StatusCode != status {
			t.Fatalf("%s %s returned %d, want %d: %s", method, endpoint, res.StatusCode, status, raw)
		}
		if result != nil {
			if err := json.Unmarshal(raw, result); err != nil {
				t.Fatal(err)
			}
		}
	}

	call("GET", "/readyz", "", 200, nil)
	const in = `{"tenant":"north","key":"demo","payload":{"label":"Job","fail_until":1},"max_attempts":1}`
	var before, duplicate queue.Job
	call("POST", "/api/jobs", in, 201, &before)
	if before.ID == "" || before.State != "queued" || before.Attempt != 0 {
		t.Fatalf("unexpected job: %+v", before)
	}
	call("POST", "/api/jobs", `{"tenant":"north","key":"demo","payload":{"fail_until":1,"label":"Job"},"max_attempts":1}`, 200, &duplicate)
	if duplicate.ID != before.ID {
		t.Fatal("equivalent JSONB created a second job")
	}
	call("POST", "/api/jobs", strings.Replace(in, "Job", "other", 1), 409, nil)
	endpoint := "/api/jobs/" + before.ID
	call("POST", endpoint+"/replay", "", 409, nil)
	call("GET", path+"/events", "", 404, nil)

	var list struct{ Jobs []queue.Job }
	call("GET", "/api/jobs?tenant=north&limit=1", "", 200, &list)
	if len(list.Jobs) != 1 || list.Jobs[0].ID != before.ID {
		t.Fatalf("unexpected list: %+v", list)
	}
	call("GET", "/api/jobs?tenant=south", "", 200, &list)
	if len(list.Jobs) != 0 {
		t.Fatal("tenant filter returned another tenant's job")
	}

	first, err := store.Claim(ctx, "worker-a", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Fail(ctx, first.ID, "worker-a", first.Fence, "simulated failure"); err != nil {
		t.Fatal(err)
	}
	var counts map[string]int64
	call("GET", "/api/counts", "", 200, &counts)
	if counts["dead"] != 1 {
		t.Fatalf("job not dead: %v", counts)
	}

	var replayed queue.Job
	call("POST", endpoint+"/replay", "", 200, &replayed)
	if replayed.Attempt != 0 || replayed.Fence != first.Fence || replayed.State != "queued" {
		t.Fatalf("incorrect replay: %+v", replayed)
	}
	second, err := store.Claim(ctx, "worker-b", 10*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if second.Fence <= first.Fence {
		t.Fatal("replay did not fence out the old worker")
	}
	if err := store.Complete(ctx, second.ID, "worker-b", second.Fence, json.RawMessage(`{"done":true}`)); err != nil {
		t.Fatal(err)
	}

	var finished queue.Job
	call("GET", endpoint, "", 200, &finished)
	if finished.State != "succeeded" || finished.LeaseUntil != nil || len(finished.Result) == 0 {
		t.Fatalf("incorrect completion: %+v", finished)
	}
	var journal struct{ Events []queue.Event }
	call("GET", endpoint+"/events", "", 200, &journal)
	var kinds []string
	for _, event := range journal.Events {
		if event.JobID != before.ID {
			t.Fatal("foreign event in journal")
		}
		kinds = append(kinds, event.Kind)
	}
	if !slices.Equal(kinds, []string{"enqueued", "claimed", "failed", "dead", "replayed", "claimed", "succeeded"}) {
		t.Fatalf("unexpected event order: %v", kinds)
	}
}

func TestConcurrentHTTPRetriesPostgres(t *testing.T) {
	store := isolatedStore(t)
	api := httptest.NewServer(New(store, nil))
	defer api.Close()
	client := api.Client()
	client.Timeout = 10 * time.Second
	type outcome struct {
		status int
		id     string
		err    error
	}
	const copies = 10
	results := make(chan outcome, copies)
	for range copies {
		go func() {
			response, err := client.Post(api.URL+"/api/jobs", "application/json", strings.NewReader(sample))
			if err != nil {
				results <- outcome{err: err}
				return
			}
			defer response.Body.Close()
			var job queue.Job
			err = json.NewDecoder(response.Body).Decode(&job)
			results <- outcome{response.StatusCode, job.ID, err}
		}()
	}
	statuses := map[int]int{}
	ids := map[string]bool{}
	for range copies {
		result := <-results
		if result.err != nil {
			t.Error(result.err)
			continue
		}
		statuses[result.status]++
		ids[result.id] = true
	}
	if statuses[201] != 1 || statuses[200] != copies-1 || len(ids) != 1 || ids[""] {
		t.Fatalf("concurrent retries yielded %v and %d IDs", statuses, len(ids))
	}
}
