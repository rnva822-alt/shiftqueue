# How ShiftQueue handles a lost worker

Suppose a producer submits an invoice, then loses the HTTP response. Retrying the request should find the same job. Now suppose a worker pauses halfway through that job. Another worker should be able to take over without letting the first one overwrite its result.

These failures need different identifiers. A **tenant and key** identify a submission. A **job ID and fence** identify one execution attempt. PostgreSQL stores both, along with the current state and an event journal. The API and workers share the [queue package](../internal/queue) and open their own database connections. A worker can finish a job while the HTTP process is offline.

## One job, two workers

This example assumes the job has attempts left and is first in line when worker B polls. Each database interaction represents a short transaction. The worker holds no row lock while executing the job.

```mermaid
sequenceDiagram
    autonumber
    participant P as Producer
    participant API as HTTP API
    participant DB as PostgreSQL
    participant A as Worker A
    participant B as Worker B

    P->>API: Submit invoice-42 for north
    API->>DB: Insert job and enqueued event
    DB-->>API: Commit job J
    API--xP: Response lost
    P->>API: Retry the same input
    API->>DB: Resolve the tenant and key
    API-->>P: 200 with job J
    A->>DB: Claim J
    DB-->>A: Attempt 1, fence 1
    A->>DB: Renew lease for fence 1
    Note over A: Worker stalls
    Note over DB: Lease deadline passes
    B->>DB: Poll, recover J and claim it
    DB-->>B: Attempt 2, fence 2
    A->>DB: Submit late result for fence 1
    DB-->>A: ErrStale
    B->>DB: Complete J with fence 2
    DB-->>B: Commit result and succeeded event
    P->>API: Read J and its history
    API->>DB: Fetch job and journal
    API-->>P: Succeeded after two claims
```

### Two producers submit the same key

[Enqueue](../internal/queue/enqueue.go) uses a unique constraint on `(tenant, idempotency_key)`. Only the successful insert adds an `enqueued` event. If another insert wins, the losing transaction compares the stored JSONB payload and attempt budget with its input. Equivalent JSON objects can have different key order. A mismatch returns HTTP 409.

The comparison runs in a **second statement**. Under PostgreSQL [Read Committed](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED), a concurrent insert can stop `ON CONFLICT DO NOTHING` from inserting even when its row was invisible to that statement's snapshot. The next statement sees the committed row. A retry returns the job's current state, which may have advanced since creation.

### Two workers compete for the last slot

A job lock alone leaves a race. With one slot left, two transactions could each count one free slot and lock different jobs. [Claim](../internal/queue/claim.go) serializes admission **per tenant**.

1. Select an eligible tenant ordered by `last_dispatch, tenant`. A tenant with overdue leases qualifies even at its cap. Take `FOR NO KEY UPDATE OF t SKIP LOCKED` on the tenant row. This excludes a competing dispatcher while remaining compatible with the foreign key's [key-share lock](https://www.postgresql.org/docs/16/explicit-locking.html#LOCKING-ROWS).
2. Recover expired jobs for that tenant with `FOR UPDATE SKIP LOCKED`. A locked running row still occupies a slot. A poll can commit a final dead letter even if it returns no job.
3. Count running rows again in a fresh statement while holding the tenant lock. Below the cap, select a ready job by `available_at, id` with `FOR UPDATE SKIP LOCKED`. Set the worker and lease deadline, increment both attempt and fence, advance the tenant's turn, and append `claimed` in the same transaction.

The default cap is two. Successful dispatches move tenants behind less recently served peers. [Skipping busy rows](https://www.postgresql.org/docs/16/sql-select.html#SQL-FOR-UPDATE-SHARE) trades strict ordering for progress. A locked tenant can miss a turn, and `ErrEmpty` can mean another dispatcher temporarily holds all eligible rows. The cap limits database leases. A stalled process may still be running after losing its lease.

## Failure and recovery

| Trigger | Next state | Timing and evidence |
| --- | --- | --- |
| First submission | `queued` | Immediately eligible. The journal starts with `enqueued`. |
| Claim | `running` | Consumes one attempt. Heartbeats renew the lease without adding events. |
| Successful completion | `succeeded` | Stores the result and clears ownership. |
| Explicit failure | `queued` or `dead` | Records `failed`. Retries wait 1, 2, 4, 8, 16, then 32 seconds, capped at 32. Exhaustion adds `dead`. |
| Expired lease | `queued` or `dead` | The next eligible poll records `expired`. A retry is due from the old deadline. Exhaustion adds `dead`. |
| Manual replay | `queued` | Only a dead job qualifies. Resets the attempt count, preserves the fence and history, and adds `replayed`. |

There is no background expiry timer. With all workers stopped, overdue jobs still appear as running. A subsequent poll performs recovery.

[Heartbeat, completion and failure](../internal/queue/transitions.go) first lock the job with `SELECT ... FOR UPDATE`. They check the running state, owner and fence, then issue a new update guarded by `lease_until > statement_timestamp()`. A transaction that waited on a row lock therefore checks PostgreSQL's time after the wait. A stale worker loses even if its replacement reused the same worker name.

The journal shares the transaction with each transition. If inserting an event fails, the job update rolls back. The [PostgreSQL tests](../internal/queue/transitions_test.go) cover this failure, lease expiry and concurrent completion versus failure.

## Where the guarantee ends

Treat job execution as **at least once**, with a finite retry budget. A worker might send an invoice and crash before recording success. Its replacement can send the same invoice again. Repeated crashes can also exhaust the budget before any invoice goes out.

For an external provider, pass a stable business identifier such as the invoice ID as its idempotency key. Using the fence would give every retry a new key. For a local database effect, extend the completion transaction to include the business write or an outbox row. An outbox relay can still redeliver, so consumers need deduplication too.

## Scaling decisions

- **Measure the polls.** The [schema](../internal/queue/migrations/001_queue.sql) indexes ready jobs and running leases separately. More workers can help independent tenants, but they still compete for a hot tenant's row. Watch queue age, empty polls and database lock waits before adding workers. At low traffic, a notification can wake idle workers. Keep periodic polling for delayed retries, expired leases and lost notifications.
- **Bound the history.** The [readiness probe](../internal/queue/ready.go) reads at most one job and accepts an empty table. Each metrics scrape still [counts all retained jobs](../internal/queue/read.go). If the count exceeds two seconds, the scrape reports `shiftqueue_database_up 0` and omits the state gauges, even when readiness passes. Consider cached aggregates and event pagination as history grows. Preserve submission keys for the agreed retry window when archiving jobs.
- **Choose a transport deliberately.** PostgreSQL keeps admission, state and history in one transaction. If polling or write volume outgrows that database, partitioning by tenant preserves local admission decisions. A broker can distribute delivery load, but publishing and updating SQL then need coordination, and the tenant cap still needs an owner.
- **Protect the deployment.** The demo trusts its callers. Before exposing it, authenticate clients, authorize tenant reads and replays, limit submission rates, separate migration and runtime privileges, and test restore procedures. Alert on expired leases and oldest ready-job age alongside the existing [state gauges and API counters](../internal/server/metrics.go).
