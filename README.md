# ShiftQueue

A PostgreSQL job queue in Go. Two workers can try to finish the same job after a network interruption. Only the worker holding the current lease can commit its result.

**[Replay a worker crash](https://rnva822-alt.github.io/shiftqueue/)** · [Architecture and tradeoffs](docs/architecture.md) · [HTTP contract](internal/server/openapi.json)

![ShiftQueue monitoring two workers, with the individual attempts and eventual recovery of a catalog sync](docs/console.png)

## Start the queue

From a checkout of this repository, run Docker Compose with the Docker daemon running.

```sh
docker compose up --build -d --wait
```

Open the [local console](http://127.0.0.1:8090) and click **Run sample**. This submits nine jobs across three tenants to a real PostgreSQL database. The two worker processes run the same handler. The sample labels describe hypothetical tasks. They never send payments, emails or webhooks.

- **Sync catalog** fails twice and succeeds on the third attempt. Watch the attempt number and the fencing token.
- **Deliver webhook** exhausts its two attempts. [Replay it](docs/dead-letter.png) to restart the attempt budget. Its unchanged payload will fail again, so use **Use as template** and lower **Fail first** to try a corrected job with a fresh key.
- Pick a tenant to narrow the table. The counters at the top describe the entire queue.

Use `docker compose down` to stop the stack. The named volume retains jobs and history. If port 8090 is busy, set `SHIFTQUEUE_PORT` before starting Compose.

## Try a stale write

Run the following while the stack is up. It creates a private schema in the demo database, uses the same queue code as the workers, then removes that schema.

```sh
docker compose exec -T api exercise
```

The first claimant deliberately stops renewing a one-second lease. A second claimant takes over. The exercise submits a late result with the original token and fails the process if PostgreSQL accepts it.

```text
worker-a claimed     attempt=1  fence=1  lease=1s
worker-b reclaimed   attempt=2  fence=2
worker-a rejected    fence=1  ErrStale
worker-b committed   state=succeeded  result={"by": "worker-b"}
```

The [recorded incident](https://rnva822-alt.github.io/shiftqueue/) shows a different experiment. A worker container was killed during an 8.5-second job. The surviving worker reclaimed it and finished with fence 2. The killed process could never submit a late result, which is why the separate stale-write exercise matters.

## Submit real work

The [reference handler](internal/worker/summary.go) computes minimum, maximum and nearest-rank p95 from integer latency samples. The optional timing controls make it possible to reproduce delays and failures.

```sh
curl -i http://127.0.0.1:8090/api/jobs \
  -H 'Content-Type: application/json' \
  -d '{
    "tenant": "store",
    "key": "checkout-latency-42",
    "payload": {
      "label": "Checkout latency",
      "measurements_ms": [18, 220, 42, 19, 33],
      "duration_ms": 8500,
      "fail_until": 0
    },
    "max_attempts": 3
  }'
```

The first submission returns HTTP 201 and a `Location` header. Repeat it to get the same job with HTTP 200. Change the measurements while keeping the tenant and key to get HTTP 409. Job keys are scoped to a tenant.

A payload can contain up to 32 KiB of JSON. A duration from 0 to 30,000 ms simulates processing time. The first `fail_until` attempts fail deliberately. A job has a budget of 1–10 attempts. Each explicit failure delays the next attempt by 1, 2, 4, 8, 16 and finally 32 seconds. Expired leases can be reclaimed on the next eligible poll.

### Stop a worker mid-job

On a local demo stack, submit the example with a new key. While it is running, check the **Worker** field. If it says `worker-b`, run the following. Substitute `worker-a` if that worker owns the lease.

```sh
docker compose kill -s SIGKILL worker-b
```

Watch for **Lease expired**, then a claim with a larger fence and a new owner. The [captured history](docs/failover.png) shows those transitions. Restart the stopped service with `docker compose start worker-b`. A normal SIGTERM drains the current job, so graceful shutdown does not reproduce this failure.

## How the queue stays consistent

| Boundary | Mechanism |
| --- | --- |
| Submission | A unique tenant and key pair and a JSONB comparison make lost HTTP responses safe to retry. |
| Dispatch | A tenant row lock, a fresh slot count and `SKIP LOCKED` coordinate competing dispatchers. The default limit is two leased jobs per tenant. |
| Ownership | Each claim increments a permanent per-job fence. The six-second lease renews every two seconds. PostgreSQL checks its own clock after taking the row lock. |
| Recovery | Polling workers recover expired jobs. When no workers are running, expired jobs wait for the next poll. |
| Audit | Every state transition and its event commit in one transaction. A replay resets the attempt count and preserves the fence. |

Execution can repeat. The fence protects the queue's result row. If you add a handler that charges a card or sends a message, the receiver also needs an idempotency contract. [The design notes](docs/architecture.md) cover failure windows, fairness, lock ordering and where the design stops scaling.

## Diagnose a stalled queue

A high queued count can mean workers have stopped. It can also mean every job is waiting for its retry timer. Check the database snapshot before scaling out.

```sh
curl -s http://127.0.0.1:8090/metrics | grep -E '^shiftqueue_(database_up|due_jobs|oldest_due_seconds|expired_leases) '
```

| Signal | How to read it |
| --- | --- |
| `shiftqueue_due_jobs` | Scheduled time has arrived. Some jobs may still need a free tenant slot. |
| `shiftqueue_oldest_due_seconds` | Time since the earliest due job became available. A rising age is a reason to check throughput and tenant limits. |
| `shiftqueue_expired_leases` | These jobs still appear under running. A worker must poll before recovery can happen. |

A [single query](internal/queue/read.go) reads the counts and ages at the same PostgreSQL timestamp. No job IDs or tenant names enter metric labels. When the database is unavailable, the API emits `shiftqueue_database_up 0` and omits the database gauges. Alert on that separately. A failed scrape tells you nothing about the length of the queue.

## Operate and test

- [Readiness](http://127.0.0.1:8090/readyz) reads at most one row from the jobs table. `/healthz` only checks the process.
- [Prometheus metrics](http://127.0.0.1:8090/metrics) include state counts, enqueue outcomes and replays. The counters are local to one API process.
- [OpenAPI](http://127.0.0.1:8090/openapi.json) describes the HTTP surface. Only internal workers can acquire and renew leases through the database.

For development, use Go 1.25+ and an isolated PostgreSQL 16 or 17 database. Set `TEST_DATABASE_URL` to a connection string for a role allowed to create schemas. Integration tests create their own schemas and skip when this variable is absent.

```sh
go mod verify
go vet ./...
go test -race -count=1 ./...
```

The suite races duplicate submissions and competing claims, tests recovery at the attempt limit, forces an event insert to fail and checks that the corresponding state change rolls back. CI also builds the Compose stack and runs the stale-write exercise.

**Deployment boundary.** The demo binds the HTTP port to loopback and uses local PostgreSQL credentials. It has no user authentication, tenant authorization or automatic retention policy. Tenants provide scheduling isolation. Do not expose the demo API to the public internet.
