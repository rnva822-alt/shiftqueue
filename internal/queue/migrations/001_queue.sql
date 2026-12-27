-- A dispatch holds a row lock on one tenant. The sequence orders turns;
-- gaps from aborted transactions carry no meaning.
CREATE SEQUENCE tenant_dispatch_seq AS bigint;

CREATE TABLE tenants (
    tenant text COLLATE "C" PRIMARY KEY CHECK (tenant ~ '^[a-zA-Z0-9_-]{1,64}$'),
    concurrency_limit integer NOT NULL DEFAULT 2 CHECK (concurrency_limit > 0),
    last_dispatch bigint NOT NULL DEFAULT 0
);
CREATE INDEX tenant_turn ON tenants (last_dispatch, tenant);

CREATE TABLE jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant text COLLATE "C" NOT NULL REFERENCES tenants (tenant),
    idempotency_key text COLLATE "C" NOT NULL CHECK (idempotency_key ~ '^[a-zA-Z0-9_-]{1,128}$'),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    state text NOT NULL DEFAULT 'queued' CHECK (state IN ('queued', 'running', 'succeeded', 'dead')),
    attempt integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL CHECK (max_attempts BETWEEN 1 AND 10),
    fence bigint NOT NULL DEFAULT 0,
    worker text NOT NULL DEFAULT '',
    lease_until timestamptz,
    available_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    last_error text NOT NULL DEFAULT '',
    result jsonb,
    UNIQUE (tenant, idempotency_key),
    CHECK (attempt BETWEEN 0 AND max_attempts AND fence >= attempt),
    CHECK (state <> 'queued' OR attempt < max_attempts),
    CHECK (state <> 'dead' OR attempt = max_attempts),
    CHECK ((state = 'running') = (lease_until IS NOT NULL)),
    CHECK ((state = 'running') = (worker <> ''))
);

CREATE INDEX jobs_ready ON jobs (tenant, available_at, id) WHERE state = 'queued';
CREATE INDEX jobs_leases ON jobs (tenant, lease_until, id) WHERE state = 'running';
CREATE INDEX jobs_recent ON jobs (created_at DESC, id DESC);
CREATE INDEX jobs_tenant_recent ON jobs (tenant, created_at DESC, id DESC);

CREATE TABLE job_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id uuid NOT NULL REFERENCES jobs (id),
    kind text NOT NULL CHECK (kind IN (
        'enqueued', 'claimed', 'expired', 'failed', 'succeeded', 'dead', 'replayed'
    )),
    at timestamptz NOT NULL DEFAULT clock_timestamp(),
    worker text NOT NULL,
    fence bigint NOT NULL,
    detail text NOT NULL
);
CREATE INDEX events_by_job ON job_events (job_id, id);
