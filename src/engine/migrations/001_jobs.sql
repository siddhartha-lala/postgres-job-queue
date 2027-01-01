CREATE TABLE jobs (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    queue text NOT NULL,
    task text NOT NULL,
    payload jsonb NOT NULL,
    result jsonb,
    status text NOT NULL CHECK (status IN ('queued','running','completed','dead','cancelled','blocked')),
    priority integer NOT NULL DEFAULT 0,
    run_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    attempts integer NOT NULL DEFAULT 0,
    max_attempts integer NOT NULL CHECK (max_attempts > 0),
    locked_by uuid,
    lease_expires_at timestamptz,
    idempotency_key text,
    fingerprint text NOT NULL,
    last_error text,
    replay_of_job_id uuid UNIQUE REFERENCES jobs ON DELETE RESTRICT,
    heartbeat_count bigint NOT NULL DEFAULT 0,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz,
    finished_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (attempts BETWEEN 0 AND max_attempts),
    CHECK ((status = 'running') = (locked_by IS NOT NULL)),
    CHECK ((status = 'running') = (lease_expires_at IS NOT NULL)),
    CHECK ((status IN ('completed','dead','cancelled')) = (finished_at IS NOT NULL))
);
CREATE INDEX jobs_ready ON jobs (queue, priority DESC, run_at, id) WHERE status='queued';
CREATE INDEX jobs_expiring ON jobs (lease_expires_at, id) WHERE status='running';
CREATE UNIQUE INDEX jobs_submission ON jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL;
