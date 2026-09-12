BEGIN;

CREATE TABLE debug_rows (
    id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    debug_text TEXT NOT NULL,
    random_number INTEGER NOT NULL,
    is_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    payload JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

INSERT INTO debug_rows (
    debug_text,
    random_number,
    is_enabled,
    payload
)
SELECT
    FORMAT('debug row %s', sequence_number),
    FLOOR(RANDOM() * 10000)::INTEGER,
    sequence_number % 2 = 1,
    JSONB_BUILD_OBJECT(
        'sequence', sequence_number,
        'source', 'local-compose-init'
    )
FROM GENERATE_SERIES(1, 5) AS generated(sequence_number);

COMMIT;
