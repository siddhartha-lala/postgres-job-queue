CREATE TABLE demo_runs (
    workflow_id uuid PRIMARY KEY REFERENCES workflows(id) ON DELETE RESTRICT,
    session_id text NOT NULL,
    client text NOT NULL,
    preset text NOT NULL,
    fault text,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX runs_by_session ON demo_runs(session_id,created_at DESC);
CREATE INDEX runs_by_date ON demo_runs(created_at);
CREATE TABLE demo_config (
    singleton boolean PRIMARY KEY CHECK (singleton),
    signing_key text NOT NULL
);
INSERT INTO demo_config VALUES (true, gen_random_uuid()::text || gen_random_uuid()::text);
