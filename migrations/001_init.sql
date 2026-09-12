BEGIN;

CREATE TABLE videos (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    storage_uri TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL CHECK (
        status IN ('uploading', 'uploaded', 'upload_failed')
    ),
    original_filename TEXT NOT NULL CHECK (original_filename <> ''),
    content_type TEXT NOT NULL CHECK (content_type <> ''),
    stored_bytes BIGINT NOT NULL CHECK (stored_bytes >= 0),
    sha256 TEXT NOT NULL CHECK (sha256 <> ''),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE jobs (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    video_id BIGINT NOT NULL REFERENCES videos(id) ON DELETE RESTRICT,
    status TEXT NOT NULL CHECK (
        status IN ('queued', 'running', 'done', 'failed')
    ),
    idempotency_key TEXT UNIQUE,
    parser_version TEXT NOT NULL CHECK (parser_version <> ''),
    settings_hash TEXT NOT NULL CHECK (settings_hash <> ''),
    attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts INTEGER NOT NULL DEFAULT 3 CHECK (max_attempts > 0),
    run_after TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    locked_by TEXT,
    lease_expires_at TIMESTAMPTZ,
    error_message TEXT NOT NULL DEFAULT '',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at TIMESTAMPTZ,
    CHECK (attempts <= max_attempts),
    CHECK ((locked_by IS NULL) = (lease_expires_at IS NULL)),
    CHECK (
        (status IN ('done', 'failed') AND completed_at IS NOT NULL)
        OR
        (status IN ('queued', 'running') AND completed_at IS NULL)
    )
);

CREATE TABLE shots (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    job_id BIGINT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    ordinal INTEGER NOT NULL CHECK (ordinal >= 0),
    start_ms BIGINT NOT NULL CHECK (start_ms >= 0),
    end_ms BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (job_id, ordinal),
    CHECK (end_ms > start_ms)
);

CREATE INDEX videos_sha256_idx
    ON videos (sha256);

CREATE INDEX jobs_video_id_idx
    ON jobs (video_id);

CREATE INDEX jobs_equivalent_parse_idx
    ON jobs (video_id, parser_version, settings_hash, status);

CREATE INDEX jobs_queued_claim_idx
    ON jobs (run_after, created_at, id)
    WHERE status = 'queued';

CREATE INDEX jobs_expired_lease_idx
    ON jobs (lease_expires_at)
    WHERE status = 'running';

CREATE INDEX jobs_latest_done_idx
    ON jobs (video_id, completed_at DESC, id DESC)
    WHERE status = 'done';

COMMIT;
