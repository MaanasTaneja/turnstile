BEGIN;

-- Tenants are seeded by hand (see 002_seed_tenants.sql); there is no tenant API.
CREATE TABLE tenants (
    namespace TEXT PRIMARY KEY,
    -- Scheduling weight. A job's virtual-clock cost is divided by its tenant's share.
    share INTEGER NOT NULL DEFAULT 1 CHECK (share > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE jobs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'succeeded', 'failed')
    ),
    idempotency_key TEXT UNIQUE,

    -- Tenant and metadata.
    namespace TEXT NOT NULL DEFAULT 'default' REFERENCES tenants (namespace),
    name TEXT NOT NULL DEFAULT '',
    description TEXT NOT NULL DEFAULT '',

    -- Spec: what the user asked to run.
    script TEXT NOT NULL DEFAULT '',
    requirements TEXT[] NOT NULL DEFAULT '{}',
    args TEXT[] NOT NULL DEFAULT '{}',
    pool TEXT NOT NULL DEFAULT 'default',
    timeout_seconds INTEGER NOT NULL DEFAULT 300 CHECK (timeout_seconds > 0),

    -- Virtual-clock deadline, stamped by the control plane. Earliest runs first.
    deadline TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Result. exit_code is NULL until the script has exited.
    exit_code INTEGER,
    stdout TEXT NOT NULL DEFAULT '',
    stderr TEXT NOT NULL DEFAULT '',
    started_at TIMESTAMPTZ,

    -- Retries. attempts counts failures on the scheduler's side (venv, pip,
    -- starting Python); it is incremented when a run fails, not when it is
    -- claimed, so requeueing a stranded job does not use up an attempt.
    -- run_after delays a retried job (backoff).
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    run_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK (attempts <= max_attempts),
    CHECK (
        (status IN ('succeeded', 'failed') AND completed_at IS NOT NULL)
        OR
        (status IN ('queued', 'running') AND completed_at IS NULL)
    )
);

-- ClaimJob: the queued job with the earliest deadline.
CREATE INDEX jobs_queued_claim_idx
    ON jobs (deadline, id)
    WHERE status = 'queued';

-- ListJobs: a tenant's jobs in deadline order, keyset-paginated on (deadline, id).
CREATE INDEX jobs_namespace_deadline_idx
    ON jobs (namespace, deadline, id);

COMMIT;
