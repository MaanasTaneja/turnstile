BEGIN;

-- 'default' is required: jobs.namespace defaults to it.
INSERT INTO tenants (namespace, share) VALUES
    ('default', 1),
    ('acme', 1),
    ('bob', 3);

COMMIT;
